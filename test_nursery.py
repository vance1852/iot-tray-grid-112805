"""补播内核的业务规则测试。

每个测试对应现场叙述中的一条硬规则：
翻转归位、证据分级、换机闸门、隔离条件、交接实证与分次交台账。
"""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from urllib.request import Request, urlopen

from feed import Replay
from nursery.engine import Engine
from nursery.model import TraySpec

SITE = json.loads(Path("fixtures/site.json").read_text(encoding="utf-8"))
TRACE = [
    json.loads(line)
    for line in Path("fixtures/shift.ndjson").read_text(
        encoding="utf-8").splitlines()
    if line.strip()
]


def replay(events, site=None):
    engine = Engine(site or SITE)
    for event in events:
        engine.process(event)
    return engine


def ev(cursor, event, values):
    return {"cursor": cursor, "event": event, "values": values}


class TrayModelTests(unittest.TestCase):
    def test_simple_layout_maps_rows_to_segments(self):
        spec = TraySpec(SITE)
        self.assertEqual(spec.segment_ids, ["R1", "R2"])
        r1 = spec.cells("R1")
        self.assertEqual([g.label for g in r1],
                         ["R1C1", "R1C2", "R1C3", "R1C4"])
        self.assertEqual({g.lot for g in r1}, {"V7"})
        self.assertEqual(spec.lot_of("R2"), "V8")
        self.assertTrue(all(g.target_count == 1 for g in spec.cells()))

    def test_explicit_layout_with_overrides(self):
        site = {
            "tray": {
                "id": "T9", "rows": 3, "cols": 3,
                "marks": ["NW", "SE"],
                "segments": [
                    {"id": "A", "lot": "L1", "rows": [1, 2]},
                    {"id": "B", "lot": "L2", "rows": [3], "target_count": 2},
                ],
                "cells": [
                    {"row": 1, "col": 2, "isolatable": False},
                    {"row": 3, "col": 1, "lot": "L9"},
                ],
            },
            "peers": {}, "orders": [],
        }
        spec = TraySpec(site)
        self.assertEqual(len(spec.cells("A")), 6)
        self.assertEqual(spec.goal(3, 2).target_count, 2)
        self.assertFalse(spec.goal(1, 2).isolatable)
        self.assertEqual(spec.goal(3, 1).lot, "L9")
        with self.assertRaises(KeyError):
            spec.goal(9, 9)


class PulseAndWindowTests(unittest.TestCase):
    def test_forward_pulses_attach_to_physical_cells(self):
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(4, "pulse", ["drop", 1, 10, 20, 31]),
        ]
        engine = replay(events)
        labels = sorted(d.col for d in
                        engine.cells[(1, 1)].drops +
                        engine.cells[(1, 2)].drops +
                        engine.cells[(1, 3)].drops)
        self.assertEqual(labels, [1, 2, 3])
        self.assertEqual(engine.cells[(1, 1)].state, "drop_only")
        self.assertEqual(engine.cells[(1, 4)].state, "unknown")

    def test_pulses_buffered_until_window_arrives(self):
        # 脉冲先到、window 后到：不能因为缺映射就丢弃或瞎猜行号。
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "pulse", ["drop", 1, 40]),
        ]
        engine = replay(events)
        # window 未到，脉冲只缓冲不归位。
        self.assertEqual(engine.cells[(1, 4)].state, "unknown")
        self.assertEqual(engine.cells[(1, 4)].drops, [])
        engine.process(ev(4, "window", ["main", 1, "R1", [9, 20, 30, 40]]))
        self.assertEqual(len(engine.cells[(1, 4)].drops), 1)
        self.assertEqual(engine.cells[(1, 4)].state, "drop_only")

    def test_reverse_session_uses_old_orientation_not_flipped_index(self):
        # 反向装回：window 已按物理格序号给出该方向的读点（40 对应顺向第一格），
        # 旧段的读点 10 与新段的读点 40 都落在同一物理格 R1C1，而不是翻转后的 C4。
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(4, "pulse", ["drop", 1, 10]),
            ev(5, "mount", ["main", 2, "reverse", "SE"]),
            ev(6, "loaded", ["main", 2, "V8"]),
            ev(7, "window", ["main", 2, "R1", [40, 30, 20, 9]]),
            ev(8, "pulse", ["drop", 2, 40]),
        ]
        engine = replay(events)
        # 两个开机段的脉冲都落在同一物理格 R1C1。
        self.assertEqual(len(engine.cells[(1, 1)].drops), 2)
        self.assertEqual(
            {d.session for d in engine.cells[(1, 1)].drops}, {1, 2}
        )
        self.assertEqual(
            {d.lot for d in engine.cells[(1, 1)].drops}, {"V7", "V8"}
        )
        # 翻转后的同号穴 R1C4 没有收到任何脉冲。
        self.assertEqual(engine.cells[(1, 4)].drops, [])
        self.assertEqual(engine.cells[(1, 4)].state, "unknown")

    def test_late_retransmitted_pulse_interpreted_by_its_own_session(self):
        # 新开机段已建立后，旧段脉冲补传仍按旧摆放解释。
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(4, "mount", ["main", 2, "reverse", "SE"]),
            ev(5, "loaded", ["main", 2, "V8"]),
            ev(6, "window", ["main", 2, "R1", [40, 30, 20, 9]]),
            ev(7, "pulse", ["drop", 1, 31]),  # 旧段补传
        ]
        engine = replay(events)
        self.assertEqual(len(engine.cells[(1, 3)].drops), 1)
        self.assertEqual(engine.cells[(1, 3)].drops[0].lot, "V7")

    def test_duplicate_pulse_retransmission_is_deduped(self):
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(3, "pulse", ["drop", 1, 20]),
            ev(4, "pulse", ["drop", 1, 20]),
        ]
        engine = replay(events)
        self.assertEqual(len(engine.cells[(1, 2)].drops), 1)


class ScanEvidenceTests(unittest.TestCase):
    def _base(self):
        return [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(4, "pulse", ["drop", 1, 9, 20, 30, 40]),
        ]

    def test_empty_scan_overrides_drop_evidence(self):
        engine = replay(self._base() + [
            ev(5, "scan", ["main", "R1", {"empty": [4]}]),
        ])
        cell = engine.cells[(1, 4)]
        self.assertEqual(cell.state, "confirmed_empty")
        self.assertEqual(len(cell.drops), 1)  # 脉冲保留为历史，但状态以实证为准

    def test_ambiguous_corner_keeps_candidates_and_blocks_reseed(self):
        engine = replay(self._base() + [
            ev(5, "scan", ["main", "R1",
                           {"ambiguous": [{"col": 3, "candidates": ["V7"]}]}]),
        ])
        cell = engine.cells[(1, 3)]
        self.assertEqual(cell.state, "ambiguous")
        self.assertEqual(cell.ambiguous_candidates, ("V7",))
        self.assertFalse(cell.needs_reseed)

    def test_ambiguous_without_candidates_defaults_to_all_known_lots(self):
        engine = replay(self._base() + [
            ev(5, "scan", ["main", "R1", {"ambiguous": [2]}]),
        ])
        self.assertEqual(engine.cells[(1, 2)].ambiguous_candidates,
                         ("V7", "V8"))

    def test_wrong_lot_cell_excluded_from_supply(self):
        engine = replay([
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(3, "scan", ["main", "R1", {
                "seeded": [
                    {"col": 1, "lot": "V7", "count": 1},
                    {"col": 2, "lot": "V8", "count": 1},
                ],
            }]),
        ])
        good, bad = engine.cells[(1, 1)], engine.cells[(1, 2)]
        self.assertEqual(good.state, "confirmed_seeded")
        self.assertEqual(bad.state, "wrong_lot")
        self.assertTrue(bad.needs_reseed)
        ledger = {row["lot"]: row for row in engine.order_ledger()}
        self.assertEqual(ledger["V7"]["ready_undelivered_qty"], 1)
        self.assertEqual(ledger["V8"]["ready_undelivered_qty"], 0)

    def test_short_count_needs_top_up_to_target(self):
        site = json.loads(json.dumps(SITE))
        site["tray"]["target_counts"] = {"R1": 2}
        engine = Engine(site)
        for event in [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(3, "scan", ["main", "R1", {
                "seeded": [{"col": 1, "lot": "V7", "count": 1}],
            }]),
        ]:
            engine.process(event)
        cell = engine.cells[(1, 1)]
        self.assertEqual(cell.state, "short_count")
        self.assertTrue(cell.needs_reseed)

    def test_segment_scan_confirms_full_tray(self):
        engine = replay([
            ev(1, "scan", ["main", "R2", {"lot": "V8", "count": 4}]),
        ])
        self.assertTrue(all(
            engine.cells[(2, c)].state == "confirmed_seeded"
            for c in range(1, 5)
        ))

    def test_segment_scan_wrong_lot_marks_every_cell(self):
        engine = replay([
            ev(1, "scan", ["main", "R2", {"lot": "V7", "count": 4}]),
        ])
        self.assertTrue(all(
            engine.cells[(2, c)].state == "wrong_lot"
            for c in range(1, 5)
        ))


class MachineSwapTests(unittest.TestCase):
    def test_request_held_until_old_command_reconciled_terminal(self):
        events = [
            ev(1, "mount", ["main", 1, "forward", "NW"]),
            ev(2, "loaded", ["main", 1, "V7"]),
            ev(3, "accepted", ["main", "P1", "R1"]),
            ev(4, "offline", ["main", 1]),
            ev(5, "scan", ["main", "R1", {"empty": [4]}]),
            ev(6, "request", ["single", "P2", "R1", 4]),
        ]
        engine = replay(events)
        p2 = engine.commands["P2"]
        self.assertEqual(p2.state, "pending")
        self.assertIn("P2", engine.pending_requests)
        self.assertEqual(engine.emitted, [])
        # 回连证明旧任务没动作 -> 放行。
        engine.process(ev(7, "reconciled", ["main", "P1", "terminal"]))
        self.assertNotIn("P2", engine.pending_requests)
        self.assertEqual(engine.commands["P2"].state, "emitted")
        self.assertEqual(engine.emitted[0]["device"], "single")

    def test_empty_rescan_while_offline_never_reassigns_cell(self):
        events = [
            ev(1, "accepted", ["main", "P1", "R1"]),
            ev(2, "offline", ["main", 1]),
            ev(3, "scan", ["main", "R1", {"empty": [2]}]),
            ev(4, "request", ["single", "P2", "R1", 2]),
        ]
        engine = replay(events)
        self.assertTrue(any(
            b["kind"] == "await_reconcile" for b in engine.blocked
        ))
        self.assertEqual(engine.emitted, [])

    def test_reconciled_done_keeps_unverified_cells_unconfirmed(self):
        events = [
            ev(1, "accepted", ["main", "P1", "R1"]),
            ev(2, "offline", ["main", 1]),
            ev(3, "reconciled", ["main", "P1", "done"]),
        ]
        engine = replay(events)
        self.assertTrue(all(
            engine.cells[(1, c)].state == "unknown"
            for c in range(1, 5)
        ))
        self.assertTrue(all(
            engine.cells[(1, c)].held_by is None
            for c in range(1, 5)
        ))

    def test_retry_confirm_does_not_count_as_supply_without_rescan(self):
        engine = replay(TRACE[:16])
        cell = engine.cells[(1, 4)]
        self.assertEqual(cell.state, "drop_only")
        self.assertFalse(cell.deliverable)
        self.assertEqual(cell.held_by, None)

    def test_lot_mismatch_blocks_single_request(self):
        events = [
            ev(1, "mount", ["single", 1, "forward", "NW"]),
            ev(2, "loaded", ["single", 1, "V8"]),  # 装错品系
            ev(3, "scan", ["main", "R1", {"empty": [1]}]),
            ev(4, "request", ["single", "P9", "R1", 1]),
        ]
        engine = replay(events)
        self.assertEqual(engine.commands["P9"].state, "blocked")
        self.assertTrue(any(
            b["kind"] == "lot_mismatch" for b in engine.blocked
        ))


class RowIsolationTests(unittest.TestCase):
    def _site_with_unisolatable(self):
        site = json.loads(json.dumps(SITE))
        site["tray"]["cells"] = [
            {"row": 1, "col": 2, "isolatable": False}
        ]
        return site

    def test_row_reseed_refused_when_unknown_cell_not_isolatable(self):
        site = self._site_with_unisolatable()
        engine = Engine(site)
        for event in [
            ev(1, "scan", ["main", "R1", {"empty": [1]}]),
        ]:
            engine.process(event)
        # R1C2 仍是 unknown 且不可隔离 -> 行头拒绝，单孔仍可补 R1C1。
        verdict = engine.issue_row_reseed("R1")
        self.assertFalse(verdict["ok"])
        self.assertIn("R1C2", verdict["cells"])
        plan = engine.reseed_plan()
        self.assertEqual(plan["row_candidates"][0]["row_head_allowed"], False)
        self.assertEqual(
            [item["cell"] for item in plan["single_candidates"]], ["R1C1"]
        )

    def test_row_reseed_allowed_when_other_cells_seeded_or_isolatable(self):
        engine = replay([
            ev(1, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(2, "scan", ["main", "R1", {
                "seeded": [
                    {"col": 1, "lot": "V7", "count": 1},
                    {"col": 2, "lot": "V7", "count": 1},
                    {"col": 3, "lot": "V7", "count": 1},
                ],
                "empty": [4],
            }]),
        ])
        plan = engine.reseed_plan()
        self.assertTrue(plan["row_candidates"][0]["row_head_allowed"])
        verdict = engine.issue_row_reseed("R1")
        self.assertTrue(verdict["ok"])
        self.assertEqual(verdict["envelope"]["command"]["cells"], ["R1C4"])

    def test_handed_off_segment_revokes_reseed_permission(self):
        engine = replay(TRACE)
        verdict = engine.issue_row_reseed("R2")
        self.assertFalse(verdict["ok"])
        self.assertIn("移交", verdict["reason"])


class HandoffAndOrderTests(unittest.TestCase):
    def test_full_trace_matches_expected_evidence(self):
        engine = replay(TRACE)
        r1 = {s["segment"]: s for s in
              (b["evidence"] for b in engine.blocked
               if b["kind"] == "handoff_rejected" and b["segment"] == "R1")}
        self.assertIn("R1", r1)
        self.assertEqual(r1["R1"]["confirmed_seeded"], 0)
        self.assertEqual(r1["R1"]["ambiguous"], 1)
        # 光标4 的三个旧段脉冲（读点10/20/31）归位到 C1/C2/C3；
        # 光标4 的三个旧段脉冲（读点10/20/31）归位到 C1/C2/C3；
        # 光标9 的脉冲原文 ["drop",1,40] 属开机段1（失联后补传），
        # 按段1 顺向窗口归 C4，而不是按段2 反向摆放误判到 C1。
        self.assertEqual(r1["R1"]["drop_only"], 3)
        c4 = engine.cells[(1, 4)]
        self.assertEqual(
            [(d.cursor, d.device, d.session, d.source) for d in c4.drops],
            [(9, "drop", 1, "photoeye"),
             (16, "single", 1, "reseed")],
        )
        # 段2 从未收到自己的脉冲，C1 上只有段1 读点10 一笔。
        self.assertEqual(
            [(d.cursor, d.session) for d in engine.cells[(1, 1)].drops],
            [(4, 1)],
        )
        self.assertIn("R2", engine.handed_off)

    def test_handoff_requires_full_evidence_not_appearance(self):
        engine = replay([
            ev(1, "window", ["main", 1, "R1", [9, 20, 30, 40]]),
            ev(2, "pulse", ["drop", 1, 9, 20, 30, 40]),  # 看起来齐苗
            ev(3, "handoff_request", ["nursery", "R1", 4]),
        ])
        self.assertNotIn("R1", engine.handed_off)
        self.assertTrue(any(
            b["kind"] == "handoff_rejected" for b in engine.blocked
        ))

    def test_wrong_quantity_and_lot_rejected(self):
        engine = Engine(SITE)
        engine.process(ev(1, "scan",
                          ["main", "R2", {"lot": "V8", "count": 4}]))
        bad_lot = engine.evaluate_handoff("R2", "V7", 4)
        bad_qty = engine.evaluate_handoff("R2", "V8", 3)
        self.assertFalse(bad_lot["approved"])
        self.assertFalse(bad_qty["approved"])
        good = engine.evaluate_handoff("R2", "V8", 4)
        self.assertTrue(good["approved"])

    def test_split_delivery_ledger_shows_delivered_ready_and_new_demand(self):
        # R1 实证 2 格、R2 实证 4 格并交 R2；V7 订单 4，缺口须另播。
        engine = replay([
            ev(1, "scan", ["main", "R1", {
                "seeded": [
                    {"col": 1, "lot": "V7", "count": 1},
                    {"col": 2, "lot": "V7", "count": 1},
                ],
                "empty": [3, 4],
            }]),
            ev(2, "scan", ["main", "R2", {"lot": "V8", "count": 4}]),
            ev(3, "handoff", ["nursery", "R2", "V8", 4]),
        ])
        ledger = {row["lot"]: row for row in engine.order_ledger()}
        self.assertEqual(ledger["V7"]["delivered_qty"], 0)
        self.assertEqual(ledger["V7"]["ready_undelivered_qty"], 2)
        self.assertEqual(ledger["V7"]["coverable_by_segments"], 2)
        self.assertEqual(ledger["V7"]["new_sowing_demand"], 2)
        self.assertEqual(ledger["V8"]["delivered_qty"], 4)
        self.assertTrue(ledger["V8"]["complete"])


class AlternateConfigTests(unittest.TestCase):
    """换盘型、换装填品系、双行头 + 单孔头配置后仍能接单与交接。"""

    ALT_SITE = json.loads(
        Path("fixtures/site_alt.json").read_text(encoding="utf-8")
    )
    ALT_TRACE = [
        json.loads(line)
        for line in Path("fixtures/shift_alt.ndjson").read_text(
            encoding="utf-8").splitlines()
        if line.strip()
    ]

    def test_alt_layout_segments_and_target_counts(self):
        spec = TraySpec(self.ALT_SITE)
        self.assertEqual(spec.segment_ids, ["A", "B", "C"])
        self.assertEqual(spec.goal(2, 1).target_count, 2)
        self.assertFalse(spec.goal(2, 2).isolatable)
        self.assertEqual(spec.lot_of("C"), "L3")

    def test_alt_trace_end_to_end(self):
        engine = replay(self.ALT_TRACE, self.ALT_SITE)
        self.assertIn("C", engine.handed_off)
        # B 段存疑格未实证，签收被拒。
        self.assertTrue(any(
            b["kind"] == "handoff_rejected" and b["segment"] == "B"
            for b in engine.blocked
        ))
        # A 段空穴自动派给单孔头，双行头不参与单格补播。
        self.assertEqual(
            [e["command"]["ref"] for e in engine.emitted], ["Q1"]
        )
        self.assertEqual(engine.emitted[0]["device"], "single")
        ledger = {row["lot"]: row for row in engine.order_ledger()}
        self.assertEqual(ledger["L3"]["delivered_qty"], 3)
        self.assertEqual(ledger["L1"]["new_sowing_demand"], 1)
        # L2 整单不允许分次，仍欠 6 株（目标按 3 格 x 2 粒计）。
        self.assertFalse(ledger["L2"]["allow_split"])

    def test_reverse_window_on_alt_tray_maps_by_physical_index(self):
        engine = replay([
            ev(1, "mount", ["row-b", 7, "reverse", "SE"]),
            ev(2, "loaded", ["row-b", 7, "L2"]),
            ev(3, "window", ["row-b", 7, "B", [30, 20, 10]]),
            ev(4, "pulse", ["drop", 7, 30]),
        ], self.ALT_SITE)
        # 反向读点 30 是顺向第一格 R2C1，不是翻转后的 R2C3。
        self.assertEqual(len(engine.cells[(2, 1)].drops), 1)
        self.assertEqual(engine.cells[(2, 3)].drops, [])

    def test_multi_seed_segment_handoff_accepts_plant_count(self):
        # B 段三格各 2 粒、全部实证：格数口径 3 与株数口径 6 都应放行。
        engine = replay([
            ev(1, "scan", ["row-b", "B", {
                "seeded": [
                    {"col": 1, "lot": "L2", "count": 2},
                    {"col": 2, "lot": "L2", "count": 2},
                    {"col": 3, "lot": "L2", "count": 2},
                ],
            }]),
        ], self.ALT_SITE)
        evidence = engine._segment_evidence("B")
        self.assertEqual(evidence["plant_count"], 6)
        self.assertTrue(engine.evaluate_handoff("B", "L2", 3)["approved"])
        self.assertTrue(engine.evaluate_handoff("B", "L2", 6)["approved"])
        self.assertFalse(engine.evaluate_handoff("B", "L2", 5)["approved"])
        # 台账以株计：齐苗后可兑现 6 株，正好覆盖 L2 整单。
        ledger = {row["lot"]: row for row in engine.order_ledger()}
        self.assertEqual(ledger["L2"]["ready_undelivered_qty"], 6)
        self.assertEqual(ledger["L2"]["new_sowing_demand"], 0)


class IdempotencyTests(unittest.TestCase):
    def test_reprocessing_old_cursor_is_noop(self):
        engine = replay(TRACE[:10])
        before = json.dumps(engine.snapshot(), sort_keys=True)
        for record in TRACE[:10]:
            engine.process(record)
        after = json.dumps(engine.snapshot(), sort_keys=True)
        self.assertEqual(before, after)


class HttpIntegrationTests(unittest.TestCase):
    """通过 feed.Replay 的真实 HTTP 口验证重连接单与发件去重。"""

    def test_run_loop_polls_reconnects_and_posts_commands(self):
        import nursery.cli as cli_mod

        with TemporaryDirectory() as folder:
            outbox = Path(folder) / "sent.ndjson"
            server = Replay(0, TRACE, outbox)
            worker = Thread(target=server.serve_forever, args=(0.01,),
                            daemon=True)
            worker.start()
            base = f"http://127.0.0.1:{server.server_port}"
            state = Path(folder) / "state.json"
            argv = [
                "run", "--base", base,
                "--site", "fixtures/site.json",
                "--state", str(state),
                "--duration", "2", "--poll-interval", "0.05",
                "--retry-after", "0.1",
            ]
            try:
                cli_mod.main(argv)
                sent = [json.loads(line) for line in
                        outbox.read_text(encoding="utf-8").splitlines()]
                refs = [msg["command"]["ref"] for msg in sent]
                self.assertEqual(refs, ["P2"])  # P1 是外部收讫，只有 P2 需发件
                saved = json.loads(state.read_text(encoding="utf-8"))
                self.assertEqual(saved["after"], len(TRACE))
                self.assertEqual(saved["emitted_refs"], ["P2"])

                # 进程重启：重放历史后不重复发件。
                before = len(sent)
                cli_mod.main(argv)
                sent2 = [json.loads(line) for line in
                         outbox.read_text(encoding="utf-8").splitlines()]
                self.assertEqual(len(sent2), before)
            finally:
                server.shutdown()
                worker.join(timeout=2)
                server.server_close()


if __name__ == "__main__":
    unittest.main()
