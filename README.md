# 施工噪声告警改派 · 报送与取数服务

Flask 网页 + JSON API。**Parquet 按街道存明细，SQLite 管理提交与检索**，
满足告警改派后区县仍按「街道 × UTC 日期」分头取数的要求。

## 一、做成的功能

### 报送与撤回
- **成批报送**：每批是一个 JSON 数组，每条含
  `alarm_no`（告警号）、`revision`（整数修订号，≥1）、`street`（报送街道）、
  `event_time`（UTC 时刻，ISO 8601；不带时区时按 UTC 处理）、`sound_level`（声级，有限数值）。
- **撤回只填两字段**：`alarm_no` + `revision`，多填字段整批退回。
- **更正可换街道、可换 UTC 日**：直接用更高 `revision` 报送新归属；系统以每个告警号的
  最高修订为准，明细只在**现行归属**（现行街道 + 现行 UTC 日）出数，旧街道/旧日不再出数。
- **撤回的告警不出数**：撤回是该告警号的一种最高修订（tombstone），任何街道/日期都查不到。
- **迟到旧版仍留档**：低修订后到不会覆盖现行最高修订，但完整保存在 `alarm_entries`，
  可在 `/state` 页查看；旧归属不产生出数文件。
- **同号同修订原样重传只计一次**：按整批内容哈希去重（与记录顺序无关），
  返回 `duplicate`，不重复留档、不重建 Parquet。
- **内容冲突整批退回**：同号同修订内容不一致（含批次内部冲突）→ HTTP 409，
  同批所有记录都不入库；**字段校验不过** → HTTP 400，同样整批退回。
- **写入失败整批退回**：SQLite 事务回滚 + 半成品 Parquet 删除，已提交数据照旧供数
  （可用环境变量 `NOISE_FAULT_AFTER_WRITE=1` 注入故障自测）。

### 取数
- 按 `street` + `utc_date`（`YYYY-MM-DD`）查询；
- **每次查询只打开所查街道的这一份 Parquet**（SQLite 先查指针并固定版本，再只读这一个文件，
  带 `event_date` 谓词下推）；
- **查询按已提交版本出数**：查指针与登记读租约在同一事务完成，之后即使有更正/撤回
  提交切换了指针，本次查询仍按选定的文件版本返回文件版本号和明细；慢查询期间
  写入照常提交，后续查询按最新已提交版本出数；
- **旧文件无人再读才回收**：已无指针、也无查询租约的旧版本文件在提交/查询结束时清理；
  查询报错同样在 `finally` 释放租约并触发回收；
- **文件名不复用**：文件名带街道原文短哈希且版本号只增不减，旧文件被回收后其路径
  不会被别的街道或新批次占用，不会串读到对方告警；
- 所有查询都跟同一份已提交数据走：未提交事务写的文件没有指针，外部不可见。

### 网页
- `/` 报送/撤回/查询三个面板，内置 4 组报送样例 + 1 组撤回样例（一键填入），
  可直接试「改街道」和「撤回」；
- `/state` 查看批次流水（含退回原因）、全量版本留档、现行归属、各街道 Parquet 指针；
- 表单与 JSON API 共用同一套存储逻辑。

## 二、存储设计

| 存储 | 职责 |
| --- | --- |
| SQLite `batches` | 批次流水，accepted/rejected 及退回原因、请求哈希 |
| SQLite `alarm_entries` | 全量版本留档（含迟到旧版、撤回 tombstone），主键 `(alarm_no, revision)`，内容哈希冲突检测 |
| SQLite `alarm_heads` | 每个告警号的现行最高修订与现行归属/动作 |
| SQLite `street_files` | 街道 → 现行 Parquet 文件路径/版本指针 |
| SQLite `parquet_pins` | 查询读租约（查询打开文件期间持有，防止旧版本被回收） |
| Parquet（每街道一文件） | 现行有效明细：`alarm_no, revision, street, event_time(UTC), event_date, sound_level` |

提交流程（单写事务，`BEGIN IMMEDIATE` 串行化，gunicorn 单 worker 多线程）：

1. 整批先在内存做字段校验，任一不过直接退回；
2. 事务内做幂等判断与同号同修订内容哈希冲突检查；
3. 写 `alarm_entries`/推进 `alarm_heads`，只收集**真正受影响的街道**
   （新归属街道 + 改派/撤回前的旧街道）；
4. 受影响街道各写一份**新版本不可变 Parquet**（先 `.tmp` 再原子 `rename`），
   文件名带街道短哈希且版本号只增不减，并在同一事务内切换 `street_files` 指针；
5. 事务提交成功后才回收被替换的旧文件；**查询打开文件期间持有读租约
   （`parquet_pins`），旧文件有租约时不回收，查询结束（含报错）后释放**；
   任何一步失败则回滚并清理半成品，旧数据继续供数。

## 三、启动方式

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据持久化在宿主目录 `./data`（SQLite + Parquet）。健康检查：`GET /healthz`。

### 本地直接运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
NOISE_DATA_DIR=./data python -m app.wsgi     # 开发服务器
# 或 gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 app.wsgi:app
```

## 四、HTTP / JSON API

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/submit` | 成批报送，body 为记录数组 |
| `POST /submit/upsert` | 网页「成批报送」表单入口（表单字段 `records` 放 JSON 文本） |
| `POST /api/submit/withdraw` | 成批撤回，body 仅含 `alarm_no`/`revision` |
| `POST /api/query` | 表单参数 `street`、`utc_date`，返回该街道当日明细 |
| `GET  /api/state` | 批次/留档/现行归属/Parquet 指针全量视图 |
| `GET  /healthz` | 健康检查 |

同路径去掉 `/api` 前缀（`/submit`、`/submit/withdraw`、`/query`）即网页表单入口。

报送示例：

```json
[
  {"alarm_no": "A-1001", "revision": 1, "street": "朝阳门街道",
   "event_time": "2026-12-05T01:12:30Z", "sound_level": 78.4}
]
```

改派（换街道+换日，修订号加 1）：

```json
[
  {"alarm_no": "A-1001", "revision": 2, "street": "建国门街道",
   "event_time": "2026-12-06T02:20:00Z", "sound_level": 79.9}
]
```

撤回：

```json
[{"alarm_no": "A-1001", "revision": 3}]
```

## 五、自测

```bash
python -I scripts/selftest.py          # 17 个端到端用例
python -I scripts/inspect_parquet.py <parquet目录> <文件名>   # 直读 Parquet 巡检
```

覆盖场景：分头取数、乱序幂等、同键冲突/批内冲突整批退回、改街道换日只在新归属出数、
迟到旧版留档不出数、撤回与撤回幂等、字段校验、故障注入回滚无孤儿文件、
查询只打开目标街道文件（mock `read_table` 断言）、查询选定版本后并发提交仍按选定版本出数、
查询报错释放租约并回收旧文件、旧文件名不复用、并发更正+同名街道不串读、
多街道写失败后各街道照旧供数、网页路由渲染、并发 10 批次串行一致性。

## 六、未完成项 / 已知边界

- 当前环境没有 Docker 守护进程，**镜像未在本机实际构建运行**；已校验 compose/Dockerfile
  语法并在等价的本地 Python 环境完成全部功能与 HTTP 自测，首次 `docker compose up --build`
  需联网拉取 `python:3.12-slim` 与依赖包。
- 未做身份认证/鉴权与多租户隔离（需求未提及）。
- 单节点单工作进程 + SQLite 写锁，适合本场景的成批串行报送；未做分库分表/水平扩展。
- Parquet 为每街道全量重写的现行快照（不可变版本化 + 指针切换），街道数据量极大时
  可演进为分区增量文件，接口语义不变。
