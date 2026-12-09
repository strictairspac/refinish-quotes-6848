# 按件数挑中比例（零点一刻回看）

接单组在每天 00:15 回看「最近一天」的挑中比例，**只需要一个数**。本能力把
展示与挑选摊平到**条目（件）级**计数，使结果不随展示分块变化，并在回滚与
重试并发下保持幂等与一致。

## 口径

```
挑中比例 = 窗口内被已提交挑选命中的不同条目数 / 窗口内实际展示的条目行数
```

- 一次展示六件、只挑一件：分母 6、分子 1 → `1/6 ≈ 0.166666666666667`（一成多），
  不是按批次/会话计数得到的 100%。
- 把同一批六件拆成六次单件展示：仍是同样 6 个条目行、同样 1 个命中，结果不变。
  `examples/ratio-events.jsonl` 同时含两种分块（12 个条目、2 次挑中），
  两种分块各为 1/6，合计仍为 1/6。
- 分母按**展示发生时间**归入窗口；挑选通过 `(display_id, item_id)` 归属到
  具体条目，而不是挂在批次上。
- 同一逻辑挑选的重试共用 `selection_id`：`ratio_picks` 每个选择一行，
  `attempts` 累计、原始尝试写入 `ratio_pick_attempts`，任何重试组合都只计一次。
- 回滚有两种形态，都不进分子：
  1. 写事务整体回滚 —— 行根本不落地（SQLite 原子性）；
  2. 显式回滚/撤回 —— 挑选保留为 `status='rolled_back'`，条目的命中标志
     在同一事务内重算清除；若该条目另有已提交挑选则仍计命中。
- 已提交的挑选不会因后续回滚其他批次/发布而消失：比例事实表与发布代次
  （releases）相互独立，回滚发布不触碰比例数据。

## 两个「最近一天」窗口

| `--window` | 含义 | 区间（半开 `[start, end)`） |
|---|---|---|
| `settled_day`（默认，别名 `settled`/`day`/`结单日`） | 刚结束的结单日 | 基准时刻所在业务时区里，刚过去的那个自然日 `[当日 00:00, 次日 00:00)`；00:15 回看即昨天全天 |
| `rolling_24h`（别名 `24h`/`rolling`/`24小时` 等） | 截至此刻的 24 小时 | `[now-24h, now)` |

- 时间内部统一为 epoch 毫秒；`--at` / `at` 接受带偏移的 ISO8601
  （如 `2026-12-09T00:15:00+08:00`）或 epoch 秒/毫秒。
- 朴素 ISO 时间按业务时区解释，默认 UTC+8；可用 `--tz 8`、`--tz -5:30`、
  HTTP `tz` 参数或环境变量 `CATALOG_RATIO_TZ_OFFSET`（小时）覆盖。
- 边界按半开区间：恰在日界/滚动起点的事件计入新窗口侧的起点，恰在终点的不计。

## 命令行（标准输出只有一个数）

```sh
# 示例夹具：六件一批 + 六次单件，两种分块合计 12 件挑 2 件
python3 -m app --db /tmp/ratio-demo.sqlite3 ratio \
  --data examples/ratio-events.jsonl \
  --window settled_day --at 2026-12-09T00:15:00+08:00
# 0.166666666666667

# 已入库数据的滚动 24 小时回看，输出完整计数 JSON
python3 -m app ratio --window rolling_24h --at 2026-12-09T00:15:00+08:00 --format json
```

`ratio` 子命令参数：`--window`、`--at`、`--tz`、`--data`、`--format number|json`
（默认 `number`，stdout 仅一行比例，15 位有效数字；空窗口输出 `0`）。
`--data` 导入按文件路径 + SHA-256 指纹幂等：同一文件重复运行直接回放统计，
不会把重试尝试次数累加。输入错误返回结构化 JSON 错误并以退出码 2 结束。

## HTTP

所有 `/v1/ratio*` 接口都需要 `Authorization: Bearer <token>`，三种角色均可读
（`ratio` 权限已授予 viewer/editor/publisher）。

```sh
curl -H "Authorization: Bearer $CATALOG_VIEWER_TOKEN" \
  "http://127.0.0.1:19815/v1/ratio?window=settled_day&at=2026-12-09T00:15:00%2B08:00"
```

返回：

```json
{"window":"settled_day","window_label":"2026-12-08","start_ms":1796659200000,
 "end_ms":1796745600000,"tz_offset_seconds":28800,
 "denominator":1200000,"numerator":200000,"ratio":0.16666666666666666}
```

- `GET /v1/ratio`：查询参数 `window`（默认 `settled_day`）、`at`、`tz`。
  URL 里的 `+` 必须百分号编码为 `%2B`（或用客户端参数编码）。
- `POST /v1/ratio/pick`：登记一条件级挑选，body 为
  `{selection_id, display_id, item_id, ts?, actor?}`；同一 `selection_id`
  同内容重试幂等（返回 `recorded:false` 并累计 attempts），同键不同内容返回 409；
  挑选未包含在展示条目中返回 400。

既有搜索-反馈链路自动汇入同一套件级事实：`POST /v1/search` 带 `observe:true`
会把结果条目摊平写入 `ratio_items`；随后 `POST /v1/feedback` 提交
`event:"selected"` 会以稳定选择身份 `feedback:<impression>:<item>:selected`
写入挑选，重复反馈只计一次。

## 数据集文件格式（`--data`）

支持 `.json`（一个对象或事件数组）与 `.jsonl`/`.ndjson`（每行一个事件，
两遍流式扫描：先展示后挑选，保证外键目标存在）。字段名宽松兼容：

```jsonl
{"type":"display","display_id":"D000001","ts":"2026-12-08T10:00:00+08:00",
 "items":["ITM-1-0","ITM-1-1","ITM-1-2","ITM-1-3","ITM-1-4","ITM-1-5"]}
{"type":"pick","selection_id":"S000001","display_id":"D000001",
 "item_id":"ITM-1-2","ts":"2026-12-08T10:01:00+08:00"}
{"type":"pick","selection_id":"S000001","display_id":"D000001",
 "item_id":"ITM-1-2","ts":"2026-12-08T10:01:05+08:00","attempt":2}
```

- 展示 id 别名：`display_id`/`impression_id`/`batch_id`/`id`；
  条目列表别名：`items`/`item_ids`/`entries`/`pieces`/`ids`（元素可为字符串
  或 `{"id": ...}`）；时间别名：`ts`/`timestamp`/`time`/`t_ms`/`created_at`。
- 挑选 id 别名：`selection_id`/`pick_id`/`idempotency_key`/`id`
  （缺省派生为 `pick:<display>:<item>`）；目标条目别名：`item_id`/
  `picked_item`/`target_item`/`item`。
- `status`/`state`：`committed`/`ok`/`success`/`confirmed`/`selected` 为已提交；
  `rolled_back`/`rollback`/`failed`/`aborted`/`retracted` 等为回滚不计。
  也可用 `{"type":"rollback","selection_id":...}` 显式撤回。
- 顶层对象可写 `{"displays":[...], "picks":[...], "tz_offset_seconds":28800}`，
  或 `{"events":[...]}`；应用自身导出的 `impressions`/`responses` 形态
  （`event:"selected"`）同样可导入，非 selected 反馈忽略。

## Python API

```python
from app.db import Store
from app.access import Actor
from app.service import CatalogService
from app import ratio

service = CatalogService("data/catalog.sqlite3")
actor = Actor("reviewer", "publisher")          # 三角色均有 ratio 权限
report = service.item_ratio(actor, window="settled_day",
                            at="2026-12-09T00:15:00+08:00")
print(report["ratio"])                          # 唯一业务数

# 也可直接在事务内使用模块函数（压测/自定义导入）
store = Store("data/catalog.sqlite3"); store.initialize()
with store.transaction(write=True) as db:
    ratio.insert_display(db, display_id="D1", items=["a", "b", "c", "d", "e", "f"],
                         t_ms="2026-12-08T10:00:00+08:00")
    ratio.record_pick(db, selection_id="S1", display_id="D1", item_id="c",
                      t_ms="2026-12-08T10:01:00+08:00")
with store.transaction() as db:
    print(ratio.item_ratio(db, window="settled_day", now="2026-12-09T00:15:00+08:00"))
    # 独立事实连接口径，用于巡检物化标志是否漂移
    print(ratio.verify_ratio_from_facts(db, window="settled_day",
                                        now="2026-12-09T00:15:00+08:00"))
```

## 存储与性能

SQLite（WAL）新增四张表：`ratio_displays`（展示批次）、`ratio_items`
（件级条目，含维护的 `picked` 命中标志与覆盖索引 `(t_ms, picked)`）、
`ratio_picks`（每逻辑选择一行，幂等主键）、`ratio_pick_attempts`（原始尝试），
以及 `ratio_loads`（文件导入指纹）。schema 版本为 3，旧库启动时自动
`ALTER TABLE` 补列并按已提交挑选回填。

读路径是覆盖索引上的单次聚合（不回表、不做 DISTINCT 连接），聚合下推
SQLite，Python 侧只取一行；写路径在 `BEGIN IMMEDIATE` 事务内维护标志，
WAL 下读不阻塞写、写不阻塞读。

规模验证（`scripts/ratio_scale_bench.py`，固定种子可复现；下表为最终代码在
全新库上的一次完整运行，报告见 `/tmp/ratio-final/report.json`）：

| 指标 | 任务上限 | 实测（200k 展示 / 1.2M 条目 / 300k 挑选尝试） |
|---|---|---|
| 安静回读 p95（300 次，独立进程，每次新建连接） | ≤ 0.5 s | **89.9 ms**（p50 58.9 ms，p99 133.2 ms） |
| 并发混沌回读 p95（8 读线程 + 8 写线程：重试/新挑/整批回滚/撤回，898 次样本） | ≤ 0.5 s | **187.2 ms**（p50 93.3 ms，p99 372.4 ms） |
| CLI 端到端纯回读（含解释器启动，10 次） | ≤ 0.5 s | p50 ≈ 102 ms，p95 ≈ 181 ms |
| 回读进程峰值 RSS | ≤ 512 MiB | **22.1 MiB**（混沌进程 39.9 MiB） |
| 正确性 | 重试不重复、回滚不消失 | CLI 黑盒读数 = oracle `200000/1200000 = 1/6`；混沌终态标志路径 = 事实连接 = 独立台账 oracle（1,203,120 条目 / 200,430 命中），898 次并发读与全部写操作 0 错误 |

复现：

```sh
python3 scripts/ratio_scale_bench.py all --workdir /tmp/ratio-scale-bench
# 小档快速自检：
python3 -m pytest tests/test_ratio.py -q
```

## 测试

`tests/test_ratio.py` 共 25 个用例，覆盖：六件一批 vs 六次单件等价（含独立库
对照与同文件双分块夹具）、双窗口边界与时区单位、顺序/并发重试幂等、同键异内容
冲突、显式回滚/撤回与事务回滚、未曝光条目拒绝、v2→v3 迁移回填、随机数据下
SQL 物化标志/事实连接/朴素 oracle 三方对账、搜索-反馈桥接与发布回滚不清除比例、
CLI 单一数字与 JSONL 指纹幂等导入、HTTP 鉴权/路由/幂等挑选、并发读写一致性与
p95 门槛。全仓 `python3 -m unittest`（或 `pytest -q`）共 **71** 个用例全部通过。
