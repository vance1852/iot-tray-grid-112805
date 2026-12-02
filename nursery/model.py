"""盘型资料与每格状态模型。

盘型资料（site.json 的 tray 段）给出：
- 定位标记 marks（如 NW、SE）和输送方向，决定翻转后脉冲窗口的读数方向；
- 可拆开的穴段 segments，以及每段装填品系 lots；
- 每格的目标品系与目标粒数（默认每段同品系、每格一粒）。

穴格身份只按盘上的物理坐标 (row, col) 建立，与从哪头装回无关。
旧开机段补传的脉冲必须按当时的摆放方向解释，不能对应到翻转后的同号穴，
因此引擎用“开机段 + 该段编码器读点 + 窗口映射”来定位格子，而不是信任行号。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

# 每格推导状态。状态只表示当前掌握的证据，不表示对物理世界的猜测。
SEEDING_STATES = (
    "unknown",              # 尚无任何直接或间接证据
    "drop_only",            # 只有光电管落种脉冲，未经读码器实证
    "confirmed_empty",      # 补扫确认空穴，是补播的直接依据
    "ambiguous",            # 读码缺角等原因，归属仍可能互换，禁止盲目补播
    "confirmed_seeded",     # 读码器实证：品系与粒数均符合目标
    "wrong_lot",            # 实证落错品系：从该品系供苗数量中剔除
    "short_count",          # 品系对但粒数不足，按目标粒数补差
)

RESOWN_STATES = {"confirmed_empty", "short_count", "wrong_lot"}
DELIVERABLE_STATES = {"confirmed_seeded"}


@dataclass(frozen=True)
class CellGoal:
    """单格的播种目标。"""

    row: int
    col: int
    segment: str
    lot: str
    target_count: int = 1
    # 按行补播时该格能否被物理隔离（跳过/遮挡）。不可隔离的未知格会挡住整行下发。
    isolatable: bool = True

    @property
    def label(self) -> str:
        return f"R{self.row}C{self.col}"


class TraySpec:
    """解析后的盘型资料。

    兼容两种描述方式：
    - 简单盘型：segments 为段名列表，每行一段，段内格数由行列数推出；
    - 显式布局：segments 为 {"id", "lot", "rows", "target_count"} 列表，
      再用 cells 覆盖个别格的品系、粒数、可隔离性。
    """

    def __init__(self, document: dict[str, Any]):
        tray = document["tray"]
        self.tray_id: str = tray["id"]
        self.rows: int = int(tray["rows"])
        self.cols: int = int(tray["cols"])
        self.marks: tuple[str, ...] = tuple(tray.get("marks", ()))
        self.peers: dict[str, dict[str, Any]] = dict(document.get("peers", {}))
        self.orders: list[dict[str, Any]] = list(document.get("orders", []))

        self._goals: dict[tuple[int, int], CellGoal] = {}
        self._segment_cells: dict[str, list[CellGoal]] = {}
        self._parse_segments(tray)

        overrides = tray.get("cells", [])
        for item in overrides:
            key = (int(item["row"]), int(item["col"]))
            base = self._goals[key]
            self._goals[key] = _goal_with_override(base, item)

        for goal in self._goals.values():
            self._segment_cells.setdefault(goal.segment, []).append(goal)
        for cells in self._segment_cells.values():
            cells.sort(key=lambda g: (g.row, g.col))

    def _parse_segments(self, tray: dict[str, Any]) -> None:
        raw_segments = tray["segments"]
        lots = tray.get("lots", {})
        counts = tray.get("target_counts", {})
        if raw_segments and isinstance(raw_segments[0], dict):
            # 显式布局：按段声明行范围与默认品系。
            for seg in raw_segments:
                seg_id = seg["id"]
                seg_rows = seg.get("rows", [])
                lot = seg.get("lot", lots.get(seg_id))
                target = int(seg.get("target_count", counts.get(seg_id, 1)))
                for row in seg_rows:
                    for col in range(1, self.cols + 1):
                        self._goals[(row, col)] = CellGoal(
                            row=row, col=col, segment=seg_id,
                            lot=lot, target_count=target,
                        )
        else:
            # 简单盘型：每行一个穴段，行号即段序号。
            if len(raw_segments) != self.rows:
                raise ValueError("简单盘型的 segments 数量应等于行数，或改用显式布局")
            for index, seg_id in enumerate(raw_segments, start=1):
                lot = lots.get(seg_id)
                target = int(counts.get(seg_id, 1))
                for col in range(1, self.cols + 1):
                    self._goals[(index, col)] = CellGoal(
                        row=index, col=col, segment=seg_id,
                        lot=lot, target_count=target,
                    )
        missing = [
            f"R{row}C{col}"
            for row in range(1, self.rows + 1)
            for col in range(1, self.cols + 1)
            if (row, col) not in self._goals
        ]
        if missing:
            raise ValueError(f"盘型资料未覆盖全部格：{', '.join(missing)}")

    @property
    def segment_ids(self) -> list[str]:
        return list(self._segment_cells)

    def goal(self, row: int, col: int) -> CellGoal:
        return self._goals[(row, col)]

    def cells(self, segment: Optional[str] = None) -> list[CellGoal]:
        if segment is None:
            ordered = sorted(self._goals.values(), key=lambda g: (g.row, g.col))
            return list(ordered)
        return list(self._segment_cells[segment])

    def cell_label(self, row: int, col: int) -> str:
        return self._goals[(row, col)].label

    def row_cells(self, row: int) -> list[CellGoal]:
        return sorted(
            (goal for goal in self._goals.values() if goal.row == row),
            key=lambda g: g.col,
        )

    def lot_of(self, segment: str) -> Optional[str]:
        cells = self._segment_cells.get(segment)
        return cells[0].lot if cells else None


def _goal_with_override(base: CellGoal, override: dict[str, Any]) -> CellGoal:
    """按 cells 覆盖项生成新的单格目标。"""

    return CellGoal(
        row=base.row,
        col=base.col,
        segment=base.segment,
        lot=override.get("lot", base.lot),
        target_count=int(override.get("target_count", base.target_count)),
        isolatable=bool(override.get("isolatable", base.isolatable)),
    )


@dataclass
class DropEvent:
    """一次落种动作的解释结果。

    source 为 photoeye 时来自独立落种光电管（间接证据）；
    为 reseed 时来自补播机的执行确认，仍需补扫才能计入供苗。
    """

    cursor: int
    session: int
    device: str
    raw_point: int
    row: int
    col: int
    lot: Optional[str]
    segment: str
    source: str = "photoeye"


@dataclass
class CellState:
    """单个穴格的累计证据。"""

    row: int
    col: int
    state: str = "unknown"
    observed_lot: Optional[str] = None
    observed_count: Optional[int] = None
    drops: list[DropEvent] = field(default_factory=list)
    scan_cursor: Optional[int] = None
    ambiguous_candidates: tuple[str, ...] = ()
    # 指向仍占用该格、未结清的补播指令；换机期间该格不得改派。
    held_by: Optional[str] = None

    @property
    def label(self) -> str:
        return f"R{self.row}C{self.col}"

    @property
    def needs_reseed(self) -> bool:
        return self.state in RESOWN_STATES and self.held_by is None

    @property
    def deliverable(self) -> bool:
        return self.state in DELIVERABLE_STATES

    def as_dict(self) -> dict[str, Any]:
        return {
            "cell": self.label,
            "state": self.state,
            "observed_lot": self.observed_lot,
            "observed_count": self.observed_count,
            "drop_count": len(self.drops),
            "scan_cursor": self.scan_cursor,
            "ambiguous_candidates": list(self.ambiguous_candidates),
            "held_by": self.held_by,
        }
