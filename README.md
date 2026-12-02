# 穴盘翻转后的补播与分段供苗

`fixtures/site.json` 登记场地和设备约定，`fixtures/shift.ndjson` 保存本地合成班次；
`fixtures/site_alt.json` 与 `fixtures/shift_alt.ndjson` 是另一套盘型/品系/双机配置的演练资料。
所有设备、实物和数值用于演练。

## 现场问题

穴盘断电后可能从另一头装回，控制器只记得播到第几行。继续从下一行播，既可能漏掉
没落种的格，也可能把已落种的格播两遍。本项目不相信行号，而是把读码器、行进编码器、
独立落种光电管和补播机的异步消息融合成**每格证据**，再决定补播、换机和分段交接。

## 设备约定

`mount` 记录实体定位角和方向，后续 `pulse` 的第二个位置数字是开机段，剩余是该段编码器读点。
按顺向从 NW 读行，反向以 SE 对照。`scan` 的 `empty` 是真实空位，`ambiguous` 是候选不唯一。
行内序号从 1 开始。`nursery` 的 `handoff` 为实际签收。

## 业务内核（nursery 包，仅标准库）

- `nursery/model.py`：盘型、可拆穴段、每格目标品系与粒数、每格证据状态。
- `nursery/engine.py`：逐游标融合事件，输出补播计划、换机闸门、交接裁决与订单台账。
- `nursery/cli.py`：离线回放与在线接单（HTTP 长轮询 + 发件去重 + 断线重连）。

### 每格状态

| 状态 | 含义 | 能否补播 | 是否计供苗 |
| --- | --- | --- | --- |
| `unknown` | 无任何证据 | 否 | 否 |
| `drop_only` | 仅光电管脉冲，未经读码器实证 | 否 | 否 |
| `confirmed_empty` | 补扫确认空穴 | 是 | 否 |
| `ambiguous` | 读码缺角，归属仍可能互换 | 否（先补扫） | 否 |
| `confirmed_seeded` | 品系与粒数均符合目标 | 否 | 是 |
| `wrong_lot` | 落错品系 | 是（剔除后重补） | 否 |
| `short_count` | 品系对但粒数不足 | 是（补差） | 否 |

### 关键规则

1. **翻转归位**：脉冲先按开机段缓存，等该段 `window` 到达后再归位；只使用脉冲所属
   开机段自己的映射，绝不借用其他段。反向窗口（如 `[40,30,20,9]`）已按物理格序号给出
   该方向读点，直接按序号映射，不再翻转，避免错配到翻转后的同号穴。旧段失联后的补传脉冲
   按当时摆放位置和实际装填品系解释。
2. **证据分级**：读码器直接证据压过光电管间接证据。脉冲只表示“有东西落下”，确认空穴
   才是补播依据；补播机执行确认（`retry_confirm`）后仍是 `drop_only`，成活要等补扫。
3. **换机闸门**：失联设备未结清的指令占住格子。重扫暂时看到空穴也不能改派新机；等
   `reconciled` 证明旧任务无动作（`terminal`/`noop`）或记录实际结果（`done`）后，
   再按仍需补的范围放行挂起请求。
4. **按行隔离**：按行补播只有在“已落种或仍未知的格可以隔离”时才下发；存在不可隔离的
   未知/存疑格时拒绝行头，改用单孔头。格的 `isolatable` 在盘型资料里声明。
5. **分段交接**：苗床只签收已实证且确实可拆走的穴段，外观像齐苗（只有脉冲）不放行；
   实际移交后该段锁定，再播权限收回。签收数量接受格数或株数两种口径。
6. **分次交台账**：按品系统计已交数量、可兑现的剩余穴段和必须另播的新需求；多粒格按
   目标粒数折算株数，订单 `qty` 以株计。

## 班次回放

Python 3.11 或更新版本即可运行，依赖为标准库。

```bash
# 现场合成消息的 HTTP 读口/发件口（原有）
python3 feed.py inspect
python3 feed.py serve            # 监听本机 9065，可用 --port/--trace/--outbox 调整

# 业务内核：离线回放，输出全盘快照 / 每格 / 补播计划 / 订单台账
python3 -m nursery.cli replay --report snapshot
python3 -m nursery.cli replay --report cells
python3 -m nursery.cli plan
python3 -m nursery.cli replay --report orders

# 换盘型、装填品系、双机配置：换 --site/--trace 即可，内核无需改动
python3 -m nursery.cli replay --site fixtures/site_alt.json \
    --trace fixtures/shift_alt.ndjson --report orders

# 在线接单：长轮询读口、自动发件，状态落盘支持断线重连与进程重启去重
python3 -m nursery.cli run --base http://127.0.0.1:9065 \
    --state nursery_state.json --duration 5
```

`GET /observations` 的 `after` 为最后读到的游标，`limit` 为本次读取上限，返回 `items`
与供下次继续的 `after`。`POST /outbox` 接受包含 `device` 和 `command` 的 JSON，用 HTTP 202
确认信封已记录。本地发件记录不代表现场设备已完成动作。`run` 把游标、历史事件和已发指令
引用写入状态文件，重连后重放历史重建证据，且不会重复发件。

## 测试

```bash
python3 -m unittest -v
```

覆盖：顺/反向窗口映射、脉冲先于 window 的缓存归位、旧段补传按原摆放解释、补传去重、
缺角存疑、错品系剔除、缺粒补差、换机挂起与结清放行、行头隔离条件、交接实证闸门、
分次交台账、游标幂等，以及通过真实 HTTP 口的重连接单与发件去重。
