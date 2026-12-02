"""穴盘补播业务内核。

- model：盘型、穴段、每格目标与格子状态
- engine：现场事件融合、补播决策、换机闸门与分段交接
- cli：班次回放与在线接单入口
"""

from .engine import Engine
from .model import CellState, TraySpec

__all__ = ["Engine", "TraySpec", "CellState"]
