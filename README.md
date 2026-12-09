# 回漆工房·旧家具翻新报价联选

回漆的 9 人接单组为二手木家具安排翻新。店员在收件窗口核对旧漆类型、修补面积和交工日，工头按真实的同类报价接受记录调整接单顺序。

交接结果为含工艺、费用、交工时间、有效成交样本与回执凭证的可接件候选。

## 本地运行

使用 Python 3.11.2。应用只依赖标准库，SQLite 以 WAL 模式保存状态。
在新数据文件上运行演示。命令接受 JSON 文件，也可使用 `-` 从标准输入读取。

```sh
export CATALOG_DB=data/example.sqlite3
python3 -m app seed
python3 -m app demo
python3 -m app --actor demo-viewer --role viewer search examples/query.json
python3 -m app --actor demo-viewer --role viewer search examples/dirty-query.json
python3 -m app operate examples/operation.json --key sample-operation
python3 -m app --actor demo-viewer --role viewer search examples/after-query.json
python3 -m app deltas --limit 4
python3 -m unittest
```

正常样例首条结果为 `OIL-A`。异常样例命令报告结构化输入错误。
可在已配置 pytest 的测试环境中运行 `pytest -q`。

## 零点一刻：按件数的挑中比例

接单组 00:15 回看最近一天的挑中比例，标准输出只给一个数。口径是**件级**的：
窗口内展示了多少个条目（一次展示六件就是六行），其中多少个条目被已提交挑选
命中；六件挑一件即 `1/6 ≈ 0.1667`，拆成六次单件展示结果不变。同一挑选的重试
按 `selection_id` 幂等只计一次；事务回滚与显式撤回不计，已提交的挑选不会因
并发回滚/重试消失。支持「刚结束的结单日」（`settled_day`，默认）与「截至此刻
24 小时」（`rolling_24h`）两个窗口，时区默认 UTC+8。

```sh
python3 -m app --db data/ratio.sqlite3 ratio \
  --data examples/ratio-events.jsonl \
  --window settled_day --at 2026-12-09T00:15:00+08:00
# 0.166666666666667
python3 -m app ratio --window rolling_24h --format json
```

HTTP 为 `GET /v1/ratio?window=settled_day&at=...`（三角色令牌均可读），
另有 `POST /v1/ratio/pick`。搜索带 `observe` 与 `POST /v1/feedback`
（`event:"selected"`）会自动汇入该件级事实。20 万展示 / 120 万条目 / 30 万
挑选尝试规模下，回读 p95 实测约 90 ms（8 读 + 8 写并发混沌约 187 ms，上限
0.5 s；CLI 端到端含启动约 102 ms），峰值 RSS 约 22–40 MB（上限 512 MB）。字段契约、文件格式与压测复现见
[docs/ratio.md](docs/ratio.md)，规模/并发/性能脚本为
`scripts/ratio_scale_bench.py`，规则测试在 `tests/test_ratio.py`。

## 业务流程

- 09:00 核对工位恢复接单状态及最大表面面积。
- 09:15 为一平方米的橡木台面查询两条可及时交工的报价。
- 09:20 记录客户选看的报价，锁定报价金额与核算依据。
- 11:00 回录顾客对已开报价的拒绝反馈，尚无答复的样本保持未结。
- 11:05 重查同类橡木单，核对候选排序已经随有效回执变化。
- 16:30 用更正票号复核已结报价，再核对新查询中的样本与报价金额。

## HTTP 服务

通过环境变量传入三枚不同、长度至少 24 位的 ASCII 令牌。
`viewer` 可查询和反馈，`editor` 可导入和预演，`publisher` 可发布、回滚和审计。
`CATALOG_DB` 指定本地 SQLite 文件。`CATALOG_PORT` 可覆盖 Compose 的宿主机端口。

```sh
export CATALOG_VIEWER_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
export CATALOG_EDITOR_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
export CATALOG_PUBLISHER_TOKEN=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
docker compose up --build -d
```

默认 Compose 端口为 19815，健康检查为 `/healthz`。本地可运行 `python3 -m app serve --seed`。
可用接口见 [HTTP 字段](docs/http.md)，上线与回滚规则见 [变更发布](docs/releases.md)。

## 目录结构

```text
app/                  Python 应用入口、命令和 HTTP 服务
  access.py           三角色授权与请求身份
  cli*.py             JSON 子命令、输入解析和错误退出
  http_api.py         ThreadingHTTPServer 与请求并发上限
  protocol.py         版本化 HTTP 路由及 JSON 请求边界
  db.py / schema.py   SQLite WAL 初始化、事务和表约束
  inventory.py        有序输入、软撤回与草稿快照
  postings.py         版本化倒排词项及增量更新
  releases.py         发布代次、校验与回滚
  release_checks.py   样例预演及校验签名
  search.py           请求读取固定代次并分发给领域引擎
  mutations.py        在同一事务内执行领域操作和重新发布
  feedback.py        曝光与反馈登记
  ratio.py           按件数挑中比例：双窗口口径、幂等挑选、JSON/JSONL 导入与覆盖索引回读
  journal.py         幂等回执和审计事件
  domain/            本业务查询、写入规则与演示数据
    contracts.py    项目约定、演示数据和可用操作
    engine.py       在线检索、推荐或答案选择
    workflow.py     业务变更校验及生成记录变更
    calibration.py   查询和写入共用的业务规则
tests/               unittest 业务规则、并发、发布与端到端测试（含 test_ratio.py）
scripts/             ratio_scale_bench.py：二十万级规模、回滚重试并发与 p95/内存压测
examples/            正常查询、异常查询、上线操作 JSON 与 ratio-events.jsonl 分块夹具
docs/                HTTP 合约、发布运行说明与 ratio.md 比例口径契约
Dockerfile           固定到 Python 3.11.2 的基础镜像
compose.yaml         API 服务和 SQLite 命名卷
requirements.txt     空依赖清单
pyproject.toml       工程元数据和可选 pytest 发现配置
```
