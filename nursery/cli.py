"""补播内核的命令行入口。

replay：离线回放一条班次，输出每格证据、补播计划、交接与订单台账；
run   ：接 feed.py 的 HTTP 读口长轮询，融合事件并把可下发指令 POST 到发件口，
        本地保存游标和已发指令，断线重连不重复下发；
plan  ：只看当前还能补哪些格、按行头是否可隔离。
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .engine import Engine


def load_site(path: str) -> dict:
    with Path(path).open(encoding="utf-8") as source:
        return json.load(source)


def load_trace(path: str) -> list[dict]:
    with Path(path).open(encoding="utf-8") as source:
        return [json.loads(line) for line in source if line.strip()]


def _http_get(base: str, after: int, limit: int, timeout: float) -> dict:
    query = urlencode({"after": after, "limit": limit})
    with urlopen(f"{base}/observations?{query}", timeout=timeout) as reply:
        return json.load(reply)


def _http_post(base: str, envelope: dict, timeout: float) -> None:
    request = Request(
        f"{base}/outbox",
        data=json.dumps(envelope, ensure_ascii=False).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json; charset=utf-8"},
    )
    with urlopen(request, timeout=timeout) as reply:
        if reply.status != 202:
            raise RuntimeError(f"发件口返回 {reply.status}")


def cmd_replay(args: argparse.Namespace) -> None:
    site = load_site(args.site)
    engine = Engine(site)
    for record in load_trace(args.trace):
        engine.process(record)
    snapshot = engine.snapshot()
    if args.report == "snapshot":
        print(json.dumps(snapshot, ensure_ascii=False, indent=2))
    elif args.report == "cells":
        print(json.dumps(snapshot["cells"], ensure_ascii=False, indent=2))
    elif args.report == "orders":
        print(json.dumps(snapshot["orders"], ensure_ascii=False, indent=2))
    else:
        print(json.dumps(snapshot["reseed_plan"], ensure_ascii=False, indent=2))


def cmd_plan(args: argparse.Namespace) -> None:
    site = load_site(args.site)
    engine = Engine(site)
    for record in load_trace(args.trace):
        engine.process(record)
    print(json.dumps(engine.reseed_plan(), ensure_ascii=False, indent=2))


def cmd_run(args: argparse.Namespace) -> None:
    """在线接单：重连续读 + 发件去重，状态落盘以便进程重启。"""

    state_path = Path(args.state)
    site = load_site(args.site)
    engine = Engine(site)
    after = 0
    if state_path.exists():
        saved = json.loads(state_path.read_text(encoding="utf-8"))
        after = int(saved.get("after", 0))
        # 重放历史以重建证据，再用已发清单保证不重复发件。
        for record in saved.get("history", []):
            engine.process(record)
        for ref in saved.get("emitted_refs", []):
            engine._emitted_refs.add(ref)

    history: list[dict] = []
    deadline = time.monotonic() + args.duration if args.duration else None
    while True:
        try:
            page = _http_get(args.base, after, args.limit, args.timeout)
        except URLError as exc:
            print(f"读口暂不可用，{args.retry_after}s 后重连：{exc}", flush=True)
            time.sleep(args.retry_after)
            continue

        for record in page.get("items", []):
            seen = set(engine._emitted_refs)
            engine.process(record)
            history.append(record)
            # 只发本条事件处理过程中真正新增的指令，避免下一轮重复 POST。
            for envelope in engine.emitted:
                ref = envelope["command"]["ref"]
                if ref in seen:
                    continue
                _http_post(args.base, envelope, args.timeout)
                print(f"已发件 {ref} -> {envelope['device']}", flush=True)
        after = int(page.get("after", after))
        _persist(state_path, after, history, engine)

        if deadline is not None and time.monotonic() >= deadline:
            break
        if not page.get("items"):
            time.sleep(args.poll_interval)
            if deadline is not None and time.monotonic() >= deadline:
                break


def _persist(
    path: Path, after: int, history: list[dict], engine: Engine
) -> None:
    path.write_text(
        json.dumps(
            {
                "after": after,
                "history": history,
                "emitted_refs": sorted(engine._emitted_refs),
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)

    replay = sub.add_parser("replay", help="离线回放班次并输出快照")
    replay.add_argument("--site", default="fixtures/site.json")
    replay.add_argument("--trace", default="fixtures/shift.ndjson")
    replay.add_argument(
        "--report",
        choices=["snapshot", "cells", "plan", "orders"],
        default="snapshot",
    )
    replay.set_defaults(func=cmd_replay)

    plan = sub.add_parser("plan", help="输出当前补播计划")
    plan.add_argument("--site", default="fixtures/site.json")
    plan.add_argument("--trace", default="fixtures/shift.ndjson")
    plan.set_defaults(func=cmd_plan)

    run = sub.add_parser("run", help="在线接读口、自动发件")
    run.add_argument("--base", default="http://127.0.0.1:9065")
    run.add_argument("--site", default="fixtures/site.json")
    run.add_argument("--state", default="nursery_state.json")
    run.add_argument("--limit", type=int, default=100)
    run.add_argument("--timeout", type=float, default=5.0)
    run.add_argument("--retry-after", type=float, default=2.0)
    run.add_argument("--poll-interval", type=float, default=1.0)
    run.add_argument("--duration", type=float, default=0.0,
                     help=">0 时运行指定秒数后退出，便于演练；默认常驻")
    run.set_defaults(func=cmd_run)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
