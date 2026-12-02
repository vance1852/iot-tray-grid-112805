"""现场事件融合与补播决策引擎。

设计原则
--------
1. 穴格身份只按物理坐标。旧开机段补传的脉冲按“当时的摆放方向 + 实际装填品系”
   解释：脉冲先缓存，等该开机段的 window 映射到达后再归位，绝不按行号想当然。
2. 直接证据（读码器补扫）压过间接证据（光电管脉冲）。脉冲只说明“有东西落下”，
   不说明落在了哪个格、是否成活；确认空穴才是补播依据。
3. 命令收讫（accepted/request）、脉冲（pulse）、装填读回（loaded/reconciled）
   分别到达，分别建账。失联设备未结清的指令占住格子，换机不得改派。
4. 按行补播只有在“已落种或仍未知的格可以隔离”时才下发；无法隔离则改用单孔。
5. 苗床只签收已实证且确实可拆走的穴段；订单台账只统计 confirmed_seeded。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import CellGoal, CellState, DropEvent, TraySpec

TERMINAL_RECONCILE = "terminal"
ACTIONLESS_RECONCILE = ("noop", "none", "no_action")
DONE_RECONCILE = ("done", "executed", "completed", "seeded")

# 指令生命周期
CMD_PENDING = "pending"          # 已收讫，等待动作或结清证明
CMD_EMITTED = "emitted"          # 引擎已向设备发件
CMD_RECONCILED = "reconciled"    # 已结清（终端结果已记录）
CMD_BLOCKED = "blocked"          # 条件不满足，不予下发


@dataclass
class CommandRecord:
    """一条补播指令的完整台账。"""

    ref: str
    device: str
    kind: str                 # row | single
    segment: str
    cells: list[tuple[int, int]]
    lot: Optional[str]
    origin: str               # accepted | request | engine
    cursor: int
    state: str = CMD_PENDING
    reconcile_cursor: Optional[int] = None
    reconcile_status: Optional[str] = None
    note: Optional[str] = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "ref": self.ref,
            "device": self.device,
            "kind": self.kind,
            "segment": self.segment,
            "cells": [f"R{r}C{c}" for r, c in self.cells],
            "lot": self.lot,
            "origin": self.origin,
            "cursor": self.cursor,
            "state": self.state,
            "reconcile_cursor": self.reconcile_cursor,
            "reconcile_status": self.reconcile_status,
            "note": self.note,
        }


@dataclass
class _Session:
    """一次 mount 开机段：设备、方向、定位角与装填品系。"""

    session: int
    device: str
    direction: str
    mark: str
    loaded_lot: Optional[str] = None
    # segment -> 按顺向读行顺序排列的编码器读点
    windows: dict[str, list[int]] = field(default_factory=dict)


class Engine:
    """逐游标吃事件，维护全盘证据并给出可下发的补播指令。"""

    def __init__(self, site: dict[str, Any]):
        self.site = site
        self.spec = TraySpec(site)
        self.cells: dict[tuple[int, int], CellState] = {
            (g.row, g.col): CellState(g.row, g.col) for g in self.spec.cells()
        }
        self.sessions: dict[int, _Session] = {}
        # 等待 window 才能归位的脉冲：脉冲所属开机段 -> [(游标, 读点, 上报设备), ...]
        # 脉冲由独立光电管上报、window 由播种头上报，设备名不同，只能按段号键控；
        # 键本身就是脉冲的开机段，冲刷时必须取该段会话，不能被 window 所在段顶替。
        self._buffered_pulses: dict[int, list[tuple[int, int, str]]] = {}
        self.commands: dict[str, CommandRecord] = {}
        # 外部 request 引用 -> 待改派决策（held 期间挂起）
        self.pending_requests: dict[str, CommandRecord] = {}
        self.offline_devices: set[str] = set()
        self.handed_off: dict[str, dict[str, Any]] = {}
        self.blocked: list[dict[str, Any]] = []
        self.emitted: list[dict[str, Any]] = []
        self._emitted_refs: set[str] = set()
        self._auto_seq = 0
        self.cursor = 0

    # ------------------------------------------------------------------ 入口

    def process(self, record: dict[str, Any]) -> None:
        cursor = int(record["cursor"])
        if cursor <= self.cursor:
            return  # 重连补读时幂等
        self.cursor = cursor
        event = record["event"]
        values = record.get("values", [])
        handler = {
            "mount": self._on_mount,
            "loaded": self._on_loaded,
            "offline": self._on_offline,
            "online": self._on_online,
            "accepted": self._on_accepted,
            "request": self._on_request,
            "pulse": self._on_pulse,
            "window": self._on_window,
            "scan": self._on_scan,
            "reconciled": self._on_reconciled,
            "retry_confirm": self._on_retry_confirm,
            "handoff": self._on_handoff,
            "handoff_request": self._on_handoff_request,
        }.get(event)
        if handler is None:
            self.blocked.append({
                "cursor": cursor, "kind": "unknown_event", "event": event,
                "reason": f"未识别事件 {event}",
            })
            return
        handler(cursor, values)

    # ------------------------------------------------------------- 开机/装填

    def _on_mount(self, cursor: int, values: list[Any]) -> None:
        device, session, direction, mark = values
        if self.spec.marks and mark not in self.spec.marks:
            self.blocked.append({
                "cursor": cursor, "kind": "mark_mismatch",
                "mark": mark, "reason": "定位角不在盘型资料中",
            })
        if direction not in ("forward", "reverse"):
            raise ValueError(f"未知输送方向：{direction}")
        self.sessions[int(session)] = _Session(
            session=int(session), device=device,
            direction=direction, mark=mark,
        )
        self.offline_devices.discard(device)

    def _on_loaded(self, cursor: int, values: list[Any]) -> None:
        device, session, lot = values
        session = int(session)
        sess = self._session(session, device, cursor)
        sess.loaded_lot = lot

    def _on_offline(self, cursor: int, values: list[Any]) -> None:
        device = values[0]
        self.offline_devices.add(device)

    def _on_online(self, cursor: int, values: list[Any]) -> None:
        self.offline_devices.discard(values[0])

    def _session(self, session: int, device: str, cursor: int) -> _Session:
        # 补传事件可能早于本段 mount 到达（合成回放里不会，现场重连可能）。
        if session not in self.sessions:
            self.sessions[session] = _Session(session, device, "forward", "?")
            self.blocked.append({
                "cursor": cursor, "kind": "session_rebuilt",
                "session": session,
                "reason": "开机段 mount 缺失，已按补传事件重建，方向需后续 window 校正",
            })
        return self.sessions[session]

    # --------------------------------------------------------------- 指令账

    def _peer_kind(self, device: str) -> str:
        peer = self.spec.peers.get(device, {})
        group = peer.get("group")
        if group == 1:
            return "single"
        if isinstance(group, int) and group > 1:
            return "row"
        return peer.get("kind", "single")

    def _on_accepted(self, cursor: int, values: list[Any]) -> None:
        # 按行播种头的收讫：["main", "P1", "R1"]
        device, ref, segment = values[:3]
        if segment not in self.spec.segment_ids:
            self._block(cursor, "unknown_segment", ref=ref, segment=segment)
            return
        cells = [ (g.row, g.col) for g in self.spec.cells(segment) ]
        record = CommandRecord(
            ref=ref, device=device, kind="row", segment=segment,
            cells=cells,
            lot=self._loaded_lot_for(device, self.spec.lot_of(segment)),
            origin="accepted", cursor=cursor,
        )
        target_lot = self.spec.lot_of(segment)
        if record.lot != target_lot:
            self._block(cursor, "lot_mismatch", ref=ref, segment=segment,
                        loaded=record.lot, target=target_lot)
        self.commands[ref] = record
        self._hold_cells(cells, ref)

    def _on_request(self, cursor: int, values: list[Any]) -> None:
        # 单孔播种头的现场请求：["single", "P2", "R1", 4]（第4项为行内序号）
        device, ref, segment, col = values[:4]
        col = int(col)
        if segment not in self.spec.segment_ids:
            self._block(cursor, "unknown_segment", ref=ref, segment=segment)
            return
        goal = self._goal_in_segment(segment, col)
        if goal is None:
            self._block(cursor, "cell_outside_segment", ref=ref,
                        segment=segment, col=col)
            return
        # 装填品系以该设备最近开机段的 loaded 读回为准，未读回才回退目标品系。
        loaded_lot = self._loaded_lot_for(device, goal.lot)
        record = CommandRecord(
            ref=ref, device=device, kind="single", segment=segment,
            cells=[(goal.row, goal.col)], lot=loaded_lot,
            origin="request", cursor=cursor,
        )
        self.commands[ref] = record
        self._evaluate_request(record, cursor)

    def _loaded_lot_for(self, device: str, fallback: Optional[str]) -> Optional[str]:
        """取设备最近一次开机段的装填读回；从未读回则回退到目标品系。"""

        for sess in sorted(self.sessions.values(),
                           key=lambda s: s.session, reverse=True):
            if sess.device == device:
                return sess.loaded_lot if sess.loaded_lot is not None else fallback
        return fallback

    def _goal_in_segment(self, segment: str, col: int) -> Optional[CellGoal]:
        for goal in self.spec.cells(segment):
            if goal.col == col:
                return goal
        return None

    def _hold_cells(self, cells: list[tuple[int, int]], ref: str) -> None:
        for key in cells:
            holder = self.cells[key].held_by
            if holder is not None and holder != ref:
                self.blocked.append({
                    "cursor": self.cursor, "kind": "cell_busy",
                    "cell": self.spec.cell_label(*key),
                    "held_by": holder, "new_ref": ref,
                    "reason": "格已被未结清指令占用",
                })
                continue
            self.cells[key].held_by = ref

    def _release_ref(self, ref: str) -> None:
        for cell in self.cells.values():
            if cell.held_by == ref:
                cell.held_by = None

    def _evaluate_request(self, record: CommandRecord, cursor: int) -> None:
        """决定现场单孔请求能否下发；换机失联期间一律挂起。"""

        row, col = record.cells[0]
        cell = self.cells[(row, col)]
        goal = self.spec.goal(row, col)

        if record.device in self.offline_devices:
            record.state = CMD_BLOCKED
            record.note = "目标设备失联，等待回连"
            self._block(cursor, "device_offline", ref=record.ref,
                        cell=cell.label)
            return
        # 换机闸门：任何占住该格的旧指令未结清，都不得改派新机。
        if cell.held_by is not None and cell.held_by != record.ref:
            self.pending_requests[record.ref] = record
            self.blocked.append({
                "cursor": cursor, "kind": "await_reconcile",
                "ref": record.ref, "cell": cell.label,
                "held_by": cell.held_by,
                "reason": "旧设备补播任务未结清，重扫看到空穴也不得改派",
            })
            return
        if cell.state not in ("confirmed_empty", "short_count", "wrong_lot"):
            record.state = CMD_BLOCKED
            record.note = f"格状态为 {cell.state}，缺少补播实证"
            self._block(cursor, "no_reseed_evidence", ref=record.ref,
                        cell=cell.label, state=cell.state)
            return
        if record.lot != goal.lot:
            record.state = CMD_BLOCKED
            record.note = f"装填品系 {record.lot} 与目标 {goal.lot} 不符"
            self._block(cursor, "lot_mismatch", ref=record.ref,
                        cell=cell.label, loaded=record.lot, target=goal.lot)
            return
        self._emit(record)

    def _emit(self, record: CommandRecord) -> None:
        if record.ref in self._emitted_refs:
            return
        record.state = CMD_EMITTED
        self._emitted_refs.add(record.ref)
        self._hold_cells(record.cells, record.ref)
        envelope = {
            "device": record.device,
            "command": {
                "op": "reseed_row" if record.kind == "row" else "reseed_cell",
                "ref": record.ref,
                "segment": record.segment,
                "cells": [self.spec.cell_label(r, c) for r, c in record.cells],
                "lot": record.lot,
            },
        }
        self.emitted.append(envelope)

    # --------------------------------------------------------- 脉冲与窗口映射

    def _on_pulse(self, cursor: int, values: list[Any]) -> None:
        # ["drop", 开机段, 读点, ...]：第二个位置数字是开机段，其余是读点。
        device, session = values[0], int(values[1])
        points = [int(v) for v in values[2:]]
        # 只看脉冲所属开机段自己的映射：段 2 未给 window 时，
        # 绝不能借用段 1 的映射，否则反向装回的脉冲会被错配到翻转后的同号穴。
        own_session = self.sessions.get(session)
        own_window_ready = own_session is not None and bool(own_session.windows)
        if not own_window_ready:
            self._buffered_pulses.setdefault(session, []).extend(
                (cursor, point, device) for point in points
            )
            return
        for point in points:
            self._place_pulse(cursor, own_session, device, point)

    def _on_window(self, cursor: int, values: list[Any]) -> None:
        # ["main", 开机段, 穴段, [读点...]]：读点数组按行内序号 1..n 排列，
        # 即第 i 个数就是顺向第 i 格在当前摆放方向下的编码器读点。
        # 反向装回时读点自然递减（如 [40,30,20,9]），无需也不能再翻转，
        # 否则会把旧段脉冲错配到翻转后的同号穴。
        device, session, segment, points = values
        session = int(session)
        sess = self._session(session, device, cursor)
        ordered = [int(p) for p in points]
        monotonic = all(a < b for a, b in zip(ordered, ordered[1:]))
        decreasing = all(a > b for a, b in zip(ordered, ordered[1:]))
        if sess.direction == "forward" and not monotonic:
            self._block(cursor, "window_order_conflict", session=session,
                        reason="顺向窗口读点应随格序号递增")
        if sess.direction == "reverse" and not decreasing:
            self._block(cursor, "window_order_conflict", session=session,
                        reason="反向窗口读点应随格序号递减（从 SE 对照）")
        sess.windows[segment] = ordered
        # 同一开机段可能先后给多个穴段 window：只冲刷能在“本段已有映射”里
        # 找到最近邻的脉冲；其余仍留在缓冲，等后续 window，不能提前弹空。
        pending = self._buffered_pulses.get(session, [])
        remaining: list[tuple[int, int, str]] = []
        for buffered_cursor, point, buffered_device in pending:
            if self._nearest_cell(sess, point) is None:
                remaining.append((buffered_cursor, point, buffered_device))
                continue
            self._place_pulse(buffered_cursor, sess, buffered_device, point)
        if remaining:
            self._buffered_pulses[session] = remaining
        else:
            self._buffered_pulses.pop(session, None)

    def _place_pulse(
        self, cursor: int, sess: _Session, device: str, point: int
    ) -> None:
        target = self._nearest_cell(sess, point)
        if target is None:
            self.blocked.append({
                "cursor": cursor, "kind": "pulse_unmapped",
                "session": sess.session, "point": point,
                "reason": "该开机段尚无可用 window 映射",
            })
            return
        goal, matched_point = target
        cell = self.cells[(goal.row, goal.col)]
        if any(drop.raw_point == point and drop.session == sess.session
               for drop in cell.drops):
            return  # 同一脉冲补传去重
        lot = sess.loaded_lot or goal.lot
        cell.drops.append(DropEvent(
            cursor=cursor, session=sess.session, device=device,
            raw_point=point, row=goal.row, col=goal.col,
            lot=lot, segment=goal.segment,
        ))
        # 光电管是间接证据：只有在没有任何读码器实证时才停留在 drop_only。
        if cell.state == "unknown":
            cell.state = "drop_only"

    def _nearest_cell(
        self, sess: _Session, point: int
    ) -> Optional[tuple[CellGoal, int]]:
        best: Optional[tuple[CellGoal, int, int]] = None
        for segment, points in sess.windows.items():
            for goal, mapped in zip(self.spec.cells(segment), points):
                distance = abs(mapped - point)
                if best is None or distance < best[2]:
                    best = (goal, mapped, distance)
        if best is None:
            return None
        goal, mapped, _ = best
        return goal, mapped

    # ------------------------------------------------------------------ 扫描

    def _on_scan(self, cursor: int, values: list[Any]) -> None:
        # ["main", 穴段, 读数]。读数支持整段实证与逐格实证两种形态。
        device, segment, reading = values
        if segment not in self.spec.segment_ids:
            self._block(cursor, "unknown_segment", segment=segment)
            return
        if not isinstance(reading, dict):
            self._block(cursor, "bad_scan", segment=segment)
            return

        if {"lot", "count"} <= reading.keys():
            self._apply_segment_scan(cursor, segment, reading)
            return

        segment_cells = self.spec.cells(segment)
        by_col = {goal.col: goal for goal in segment_cells}
        for col in reading.get("empty", []):
            goal = by_col.get(int(col))
            if goal:
                self._mark_empty(cursor, goal)
        for item in reading.get("ambiguous", []):
            # 缺角可能只给序号，也可能带候选品系。
            if isinstance(item, dict):
                col = int(item["col"])
                candidates = tuple(item.get("candidates", ()))
            else:
                col, candidates = int(item), ()
            goal = by_col.get(col)
            if goal:
                self._mark_ambiguous(cursor, goal, candidates)
        for item in reading.get("wrong_lot", []):
            goal = by_col.get(int(item["col"]))
            if goal:
                self._mark_wrong_lot(cursor, goal, item)
        for item in reading.get("seeded", []):
            goal = by_col.get(int(item["col"]))
            if goal:
                self._mark_seeded(cursor, goal, item)
        for col in reading.get("short_count", []):
            goal = by_col.get(int(col))
            if goal:
                cell = self.cells[(goal.row, goal.col)]
                cell.state = "short_count"
                cell.scan_cursor = cursor
                cell.observed_lot = goal.lot

    def _apply_segment_scan(
        self, cursor: int, segment: str, reading: dict[str, Any]
    ) -> None:
        lot = reading["lot"]
        count = int(reading["count"])
        cells = self.spec.cells(segment)
        if lot != self.spec.lot_of(segment):
            # 整段品系不符：逐格记 wrong_lot，全部从该品系供苗数量剔除。
            for goal in cells:
                self._mark_wrong_lot(cursor, goal,
                                     {"lot": lot, "count": count})
            return
        if count != len(cells):
            self.blocked.append({
                "cursor": cursor, "kind": "segment_count_gap",
                "segment": segment, "count": count,
                "expected": len(cells),
                "reason": "整段实证粒数与格数不符，需逐格补扫",
            })
        for goal in cells:
            cell = self.cells[(goal.row, goal.col)]
            cell.state = "confirmed_seeded"
            cell.observed_lot = lot
            cell.observed_count = goal.target_count
            cell.scan_cursor = cursor
            cell.ambiguous_candidates = ()

    def _mark_empty(self, cursor: int, goal: CellGoal) -> None:
        cell = self.cells[(goal.row, goal.col)]
        cell.state = "confirmed_empty"
        cell.observed_lot = None
        cell.observed_count = 0
        cell.scan_cursor = cursor
        cell.ambiguous_candidates = ()

    def _mark_ambiguous(
        self, cursor: int, goal: CellGoal, candidates: tuple[str, ...]
    ) -> None:
        cell = self.cells[(goal.row, goal.col)]
        cell.state = "ambiguous"
        cell.scan_cursor = cursor
        if not candidates:
            # 缺一角时归属仍可能互换：候选默认取同段目标品系及全盘出现过的品系。
            candidates = tuple(sorted({
                g.lot for g in self.spec.cells() if g.lot
            }))
        cell.ambiguous_candidates = candidates

    def _mark_wrong_lot(
        self, cursor: int, goal: CellGoal, reading: dict[str, Any]
    ) -> None:
        cell = self.cells[(goal.row, goal.col)]
        cell.state = "wrong_lot"
        cell.observed_lot = reading.get("lot")
        cell.observed_count = reading.get("count")
        cell.scan_cursor = cursor
        cell.ambiguous_candidates = ()

    def _mark_seeded(
        self, cursor: int, goal: CellGoal, reading: dict[str, Any]
    ) -> None:
        cell = self.cells[(goal.row, goal.col)]
        observed_lot = reading.get("lot", goal.lot)
        observed_count = reading.get("count", goal.target_count)
        cell.observed_lot = observed_lot
        cell.observed_count = observed_count
        cell.scan_cursor = cursor
        cell.ambiguous_candidates = ()
        if observed_lot != goal.lot:
            cell.state = "wrong_lot"
        elif int(observed_count) < goal.target_count:
            cell.state = "short_count"
        else:
            cell.state = "confirmed_seeded"

    # ------------------------------------------------------------- 结清/重试

    def _on_reconciled(self, cursor: int, values: list[Any]) -> None:
        # ["main", "P1", "terminal"]：回连后旧任务的结清证明。
        device, ref, status = values[:3]
        record = self.commands.get(ref)
        if record is None:
            self._block(cursor, "unknown_command", ref=ref)
            return
        record.state = CMD_RECONCILED
        record.reconcile_cursor = cursor
        record.reconcile_status = status

        if status == TERMINAL_RECONCILE or status in ACTIONLESS_RECONCILE:
            # 旧任务没有动作：格子维持扫描实证，释放占用并放行挂起的改派。
            self._release_ref(ref)
            self._resume_pending(cursor, ref)
        elif status in DONE_RECONCILE:
            # 记录了实际结果：按仍需补的范围处理，未实证的格回到 unknown。
            for row, col in record.cells:
                cell = self.cells[(row, col)]
                if cell.held_by == ref:
                    cell.held_by = None
                if cell.state in ("drop_only", "unknown"):
                    cell.state = "unknown"
            self._resume_pending(cursor, ref)
        else:
            # 带结果的其他状态：保守释放占用，等待补扫定论。
            self._release_ref(ref)
            self._resume_pending(cursor, ref)

    def _on_retry_confirm(self, cursor: int, values: list[Any]) -> None:
        # ["single", "R1", 4, "P2"]：补播机确认单孔补播已执行。
        device, segment, col, ref = values
        record = self.commands.get(ref)
        if record is None:
            self._block(cursor, "unknown_command", ref=ref)
            return
        record.state = CMD_RECONCILED
        record.reconcile_cursor = cursor
        record.reconcile_status = "retry_done"
        self._release_ref(ref)
        self._resume_pending(cursor, ref)
        # 执行不等于成活：格仍需补扫确认，台账在确认前不计供苗。
        session_id = self._latest_session_id(device)
        for row, col_key in record.cells:
            cell = self.cells[(row, col_key)]
            # 单孔补播机可能没有自己的 mount：沿用该格既有脉冲的开机段，
            # 使补播动作仍能按当时摆放解释；都没有时再回退到设备最近段。
            drop_session = (
                cell.drops[-1].session if cell.drops else session_id
            )
            cell.drops.append(DropEvent(
                cursor=cursor, session=drop_session, device=device,
                raw_point=-1, row=row, col=col_key,
                lot=record.lot, segment=segment, source="reseed",
            ))
            if cell.state in ("confirmed_empty", "unknown"):
                cell.state = "drop_only"

    def _latest_session_id(self, device: str) -> int:
        for sess in sorted(self.sessions.values(),
                           key=lambda s: s.session, reverse=True):
            if sess.device == device:
                return sess.session
        return -1

    def _resume_pending(self, cursor: int, settled_ref: str) -> None:
        """旧指令结清后，重新评估挂起的改派请求。

        只要目标格不再被任何未结清指令占用（已释放成 None，或占用者本身
        就是刚结清的指令），就重新走一遍完整闸门；仍被占用则继续挂起。
        """

        due = [
            ref for ref, record in self.pending_requests.items()
            if self.cells[record.cells[0]].held_by in (None, settled_ref)
        ]
        for ref in due:
            record = self.pending_requests.pop(ref)
            self._evaluate_request(record, cursor)

    # ------------------------------------------------------------------ 交接

    def _segment_evidence(self, segment: str) -> dict[str, Any]:
        goals = self.spec.cells(segment)
        cells = [self.cells[(g.row, g.col)] for g in goals]
        seeded_goals = [
            g for g in goals
            if self.cells[(g.row, g.col)].deliverable
        ]
        return {
            "segment": segment,
            "lot": self.spec.lot_of(segment),
            "size": len(cells),
            # 株数：按每格目标粒数折算，供多粒盘与订单（以株计）对账。
            "plant_count": sum(g.target_count for g in goals),
            "confirmed_seeded": sum(c.deliverable for c in cells),
            "confirmed_seeded_plants": sum(
                g.target_count for g in seeded_goals
            ),
            "confirmed_empty": sum(c.state == "confirmed_empty" for c in cells),
            "ambiguous": sum(c.state == "ambiguous" for c in cells),
            "wrong_lot": sum(c.state == "wrong_lot" for c in cells),
            "short_count": sum(c.state == "short_count" for c in cells),
            "drop_only": sum(c.state == "drop_only" for c in cells),
            "unknown": sum(c.state == "unknown" for c in cells),
            "held": sum(c.held_by is not None for c in cells),
        }

    def evaluate_handoff(self, segment: str, lot: str, qty: int) -> dict[str, Any]:
        """苗床签收前的实证闸门：只签已实证且确实可拆走的穴段。

        签收数量接受两种口径：格数（size）或株数（plant_count），
        由现场与苗床约定；两者都必须与实证结果对齐。
        """

        reasons: list[str] = []
        if segment not in self.spec.segment_ids:
            reasons.append("穴段不在盘型资料中，不可拆走")
            return {"approved": False, "segment": segment, "reasons": reasons}
        if segment in self.handed_off:
            reasons.append("穴段已签收，不能重复供货")
        evidence = self._segment_evidence(segment)
        if lot != evidence["lot"]:
            reasons.append(
                f"装填品系 {lot} 与段目标 {evidence['lot']} 不符"
            )
        valid_qty = qty in (evidence["size"], evidence["plant_count"])
        if not valid_qty:
            reasons.append(
                f"签收数量 {qty} 既不等于格数 {evidence['size']}，"
                f"也不等于实证株数 {evidence['plant_count']}"
            )
        if evidence["confirmed_seeded"] != evidence["size"]:
            reasons.append(
                "存在未实证格："
                f"空穴 {evidence['confirmed_empty']}、存疑 {evidence['ambiguous']}、"
                f"错品系 {evidence['wrong_lot']}、缺粒 {evidence['short_count']}、"
                f"仅脉冲 {evidence['drop_only']}、未知 {evidence['unknown']}"
            )
        if evidence["held"]:
            reasons.append(f"仍有 {evidence['held']} 格被未结清补播指令占用")
        return {
            "approved": not reasons,
            "segment": segment,
            "lot": lot,
            "qty": qty,
            "evidence": evidence,
            "reasons": reasons,
        }

    def _on_handoff_request(self, cursor: int, values: list[Any]) -> None:
        # ["nursery", "R1", 4]：班组发起的分段签收申请。
        _device, segment, qty = values
        lot = self.spec.lot_of(segment)
        verdict = self.evaluate_handoff(segment, lot, int(qty))
        verdict["cursor"] = cursor
        if verdict["approved"]:
            self._do_handoff(cursor, segment, lot, int(qty))
        else:
            self.blocked.append({
                "cursor": cursor, "kind": "handoff_rejected",
                **{k: v for k, v in verdict.items() if k != "approved"},
            })

    def _on_handoff(self, cursor: int, values: list[Any]) -> None:
        # ["nursery", "R2", "V8", 4]：现场记录的实际签收，仍须过实证闸门。
        _device, segment, lot, qty = values
        verdict = self.evaluate_handoff(segment, lot, int(qty))
        if verdict["approved"]:
            self._do_handoff(cursor, segment, lot, int(qty))
        else:
            self.blocked.append({
                "cursor": cursor, "kind": "handoff_rejected",
                "segment": segment, "reasons": verdict["reasons"],
                "evidence": verdict.get("evidence"),
            })

    def _do_handoff(self, cursor: int, segment: str, lot: str, qty: int) -> None:
        self.handed_off[segment] = {
            "cursor": cursor, "segment": segment, "lot": lot, "qty": qty,
        }
        # 实际移交后锁段：该段不再接受补播下发。
        for goal in self.spec.cells(segment):
            self.cells[(goal.row, goal.col)].held_by = "HANDOFF"

    # ------------------------------------------------------------- 补播决策

    def reseed_plan(self) -> dict[str, Any]:
        """当前全盘还能补哪些格、按行下发是否可隔离。"""

        row_plan: list[dict[str, Any]] = []
        singles: list[dict[str, Any]] = []
        for row in range(1, self.spec.rows + 1):
            goals = self.spec.row_cells(row)
            targets = [
                g for g in goals
                if self.cells[(g.row, g.col)].needs_reseed
                and self._not_handed(g)
            ]
            if not targets:
                continue
            others = [g for g in goals if g not in targets]
            protectable = all(
                g.isolatable or self.cells[(g.row, g.col)].deliverable
                for g in others
            )
            entry = {
                "row": row,
                "segment": targets[0].segment,
                "lot": targets[0].lot,
                "targets": [g.label for g in targets],
                "protect": [g.label for g in others],
                "row_head_allowed": protectable,
                "blocker": None if protectable else
                "存在不可隔离的未知/存疑格，按行补播会误伤，改用单孔头",
            }
            row_plan.append(entry)
            for goal in targets:
                singles.append({
                    "cell": goal.label, "segment": goal.segment,
                    "lot": goal.lot,
                    "target_count": goal.target_count,
                    "state": self.cells[(goal.row, goal.col)].state,
                })
        return {"row_candidates": row_plan, "single_candidates": singles}

    def _not_handed(self, goal: CellGoal) -> bool:
        return goal.segment not in self.handed_off

    def dispatch_decision(self, device: Optional[str] = None) -> dict[str, Any]:
        """给在线循环用的可下发清单与挂起原因。"""

        plan = self.reseed_plan()
        chosen: list[dict[str, Any]] = []
        for entry in plan["row_candidates"]:
            head = self._find_peer("row", device)
            if head is None or not entry["row_head_allowed"]:
                continue
            if head in self.offline_devices:
                continue
            chosen.append({
                "device": head, "kind": "row",
                "segment": entry["segment"], "cells": entry["targets"],
                "protect": entry["protect"], "lot": entry["lot"],
            })
        for entry in plan["single_candidates"]:
            head = self._find_peer("single", device)
            if head is None or head in self.offline_devices:
                continue
            chosen.append({
                "device": head, "kind": "single",
                "segment": entry["segment"], "cells": [entry["cell"]],
                "lot": entry["lot"],
            })
        return {
            "dispatchable": chosen,
            "held_requests": [
                record.as_dict() for record in self.pending_requests.values()
            ],
            "offline_devices": sorted(self.offline_devices),
        }

    def _find_peer(
        self, kind: str, device: Optional[str]
    ) -> Optional[str]:
        if device and self._peer_kind(device) == kind:
            return device
        for name in self.spec.peers:
            if self._peer_kind(name) == kind:
                return name
        return None

    def issue_row_reseed(
        self, segment: str, device: Optional[str] = None
    ) -> dict[str, Any]:
        """主动下发按行补播；隔离条件不满足时拒绝并给出原因。"""

        if segment in self.handed_off:
            return {"ok": False, "reason": "穴段已移交，再播权限已收回"}
        goals = self.spec.cells(segment)
        targets = [g for g in goals if self.cells[(g.row, g.col)].needs_reseed]
        if not targets:
            return {"ok": False, "reason": "段内没有待补格"}
        others = [g for g in goals if g not in targets]
        if not all(
            g.isolatable or self.cells[(g.row, g.col)].deliverable
            for g in others
        ):
            return {
                "ok": False,
                "reason": "已落种或未知格无法隔离，按行补播不可下发，请用单孔头",
                "cells": [g.label for g in others if not g.isolatable],
            }
        head = self._find_peer("row", device)
        if head is None:
            return {"ok": False, "reason": "没有按行播种头"}
        self._auto_seq += 1
        ref = f"E{self._auto_seq}"
        record = CommandRecord(
            ref=ref, device=head, kind="row", segment=segment,
            cells=[(g.row, g.col) for g in targets],
            lot=self.spec.lot_of(segment), origin="engine",
            cursor=self.cursor,
        )
        self.commands[ref] = record
        self._emit(record)
        return {"ok": True, "ref": ref, "envelope": self.emitted[-1]}

    # ------------------------------------------------------------- 订单台账

    def order_ledger(self) -> list[dict[str, Any]]:
        """分次交可见：已交数量、可兑现剩余、必须另播的新需求。"""

        delivered: dict[str, int] = {}
        for handoff in self.handed_off.values():
            delivered[handoff["lot"]] = (
                delivered.get(handoff["lot"], 0) + handoff["qty"]
            )
        ready_undelivered: dict[str, int] = {}
        for goal in self.spec.cells():
            cell = self.cells[(goal.row, goal.col)]
            # 订单以株（粒）计：多粒格按目标粒数折算，不能按格数算。
            if cell.deliverable and goal.segment not in self.handed_off:
                ready_undelivered[goal.lot] = (
                    ready_undelivered.get(goal.lot, 0) + goal.target_count
                )
        ledger = []
        for order in self.spec.orders:
            lot, qty = order["lot"], int(order["qty"])
            handed = delivered.get(lot, 0)
            ready = ready_undelivered.get(lot, 0)
            fulfilled = min(handed, qty)
            outstanding = max(0, qty - handed)
            coverable = min(ready, outstanding)
            new_demand = max(0, outstanding - ready)
            ledger.append({
                "lot": lot,
                "ordered_qty": qty,
                "allow_split": bool(order.get("allow_split", False)),
                "delivered_qty": handed,
                "ready_undelivered_qty": ready,
                "outstanding_qty": outstanding,
                "coverable_by_segments": coverable,
                "new_sowing_demand": new_demand,
                "complete": handed >= qty,
            })
        return ledger

    # ------------------------------------------------------------------ 快照

    def snapshot(self) -> dict[str, Any]:
        return {
            "cursor": self.cursor,
            "tray": self.spec.tray_id,
            "cells": [
                self.cells[(g.row, g.col)].as_dict()
                for g in self.spec.cells()
            ],
            "segments": [
                self._segment_evidence(seg) for seg in self.spec.segment_ids
            ],
            "commands": [cmd.as_dict() for cmd in self.commands.values()],
            "emitted": self.emitted,
            "handoffs": list(self.handed_off.values()),
            "blocked": self.blocked,
            "reseed_plan": self.reseed_plan(),
            "orders": self.order_ledger(),
            "offline_devices": sorted(self.offline_devices),
        }

    def _block(self, cursor: int, kind: str, **detail: Any) -> None:
        self.blocked.append({"cursor": cursor, "kind": kind, **detail})
