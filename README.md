# 跨机房迁库流水号（GSNS）

两个**可独立重启**的 FastAPI 实例，各连一套独立 PostgreSQL：旧库（`old`，控制端）
与新库（`new`，接收端）。迁库期间两端都要登记发布、流水号只能发一次，本工程用
「总区间 + 旧库连续预留前段 + 封段后把未用尾号交给新库」的协议实现，并额外支持
**客户端改投（re-route）与旧站回执分批同步**：超时改投的请求可标明来源，新站先
同步旧站回执、按原流水号重放，只有旧站封段且回执搬齐后才为找不到的旧键发号。

- 操作面板：`/docs`（纯本地 HTML/JS，无外网依赖）
- 原始 OpenAPI：`/openapi.json`；Swagger UI：`/swagger`（值班员在新站 `/swagger` 分批同步回执）
- 一键部署：`docker compose up -d --build`，旧库 <http://localhost:8001/docs>，
  新库 <http://localhost:8002/docs>

---

## 1. 号码空间与规则

在 `/docs` 两端分别设置（两端必须一致）：

| 参数 | 含义 | 示例 |
| --- | --- | --- |
| `lo`, `hi` | 编号总区间 | `1000 .. 1099` |
| `reserve` | 给旧库预留的**连续前段**长度 | `50` |

派生：

```
保留段（旧库独占）  [lo,            lo+reserve-1]   = 1000 .. 1049
段外（新库随时可发）[lo+reserve,    hi]             = 1050 .. 1099
尾号（封段后交给新库）[ceiling+1,  lo+reserve-1]
```

- **旧库**只从保留段发号，从低到高；断联时照常发。
- **新库**任何时刻都能发**段外**号（断联也可以）。
- **封段**时旧库按「封段那一刻已经入库」的最高流水号 `ceiling` 收口：
  已提交的号全部保留，`ceiling` 以上的未用尾号交给新库；封段后旧库**停发**。
- **交接**后新库先发尾号（从 `ceiling+1` 起），尾号用完后继续发段外号。
- 没有可用号时一律拒绝（`409 no_numbers_available`），绝不重号。

## 1A. 改投请求与旧站回执同步

迁库期间客户端把**超时的发布请求改投新站**时，可在 `POST /api/releases` 上带
`origin="old"` 和**原 `client_ref`**，标明这笔请求原先发往旧站；不带 `origin`
（或 `origin="new"`）的请求一律按新站原规则处理。

### 1A.1 两个幂等命名空间

`releases` 表以 `(origin, client_ref)` 作为幂等唯一键：

| origin | 含义 | 流水号来源 |
| --- | --- | --- |
| `new` | 新站本地发布（默认） | 尾号 ∪ 段外号 |
| `old` | 旧站回执副本，或旧键在新站的迟到分配 | 旧站预留号（回执）/ 新站分配（迟到键） |

因此**旧站和新站用过的同名 `client_ref` 各自有效、互不干扰**；同一 origin 内
重试仍返回同一笔。旧站所有记录都归在 `old` 命名空间。

### 1A.2 旧键处理顺序（新站）

1. **命中已同步回执** → 直接返回该回执的**原流水号和原标题**，
   `idempotent_replay: true`。这是纯本地读，**即使旧站断联也能返回**。
2. **找不到旧键** → 先返回 `409 receipt_pending`（提示待同步），**绝不先发号**，
   否则可能与旧站已提交的号撞单。
3. 只有当**旧站已封段且旧站回执全部搬齐**（同步状态 `complete=true`）后，新站才
   为该键分配一个号；此后该键的任何重试都返回这同一笔（同流水号、同标题）。
4. `origin="old"` 却不带 `client_ref` 的请求无法与回执关联，返回
   `400 client_ref_required`。

### 1A.3 分批同步（值班员从新站 `/swagger` 触发）

- `POST /api/sync/receipts?limit=1..100`（默认 50）：新站向旧站
  `GET /internal/receipts` 拉取**一批**已入库回执，落库后推进游标。
- **旧站仍在发号时也能搬**：旧站接口是只读的，按流水号升序返回已提交行。
- **断联/重启续传**：游标（已落库的最高旧站流水号）存在新站 PostgreSQL；对端
  不可达时返回 `503 sync_peer_unavailable` 且游标不动，恢复或重启后从该位置续搬。
- **不阻塞新站**：对旧站的 HTTP 读取在本地写事务/咨询锁**之外**完成；等待旧站
  回包期间，新站正常发布、已同步旧键的重放都能立即完成（测试有专门覆盖）。
- 整批插入 + 游标推进 + 完成位是同一个持锁事务，崩溃时整批回滚、重拉幂等。
- `GET /api/sync/status` 查看游标、已搬条数、旧站封段快照与 `complete` 完成位。
- 「搬齐」口径：旧站回报 `sealed=true`、本批 `has_more=false` 且新站已搬行数等于
  旧站已提交总数，三者同时满足才置 `complete=true`（落库为持久闩锁）。

## 2. 实现

```
app/
  db.py            SQLAlchemy Core、schema、迁移、事务/重试辅助、事件日志
  numbering.py     编号协议（配置 / 发号 / 封段 / 收尾号 / 幂等 / 回执同步）
  instance_app.py  FastAPI 应用工厂 + HTTP 交接 + 回执同步 + 中间件
  docs.html        /docs 操作面板（内联 CSS/JS）
  ui.py            /docs 渲染
drills/
  labctl.py        无 Docker 环境下的两套 PostgreSQL + 两个 uvicorn 实验台
  run_drills.py    断联 / 封段 / 重启 / 回执同步 演练（可跑 compose 或 lab）
tests/
  harness.py       进程内起两套真实 PG + 两个真实 uvicorn
  test_numbering.py    19 个端到端用例（区间/封段/交接/幂等）
  test_receipt_sync.py 14 个端到端用例（同名键/回执同步/断联续传/待同步闸门）
docker-compose.yml / Dockerfile / Makefile / requirements*.txt
```

### 2.1 关键设计

**每个站点一个数据库，站点间只走 HTTP。** 每个实例只连自己的 PostgreSQL，把
状态（区间、封段位、`ceiling`、尾号、事件）全部落库；进程无状态，杀掉重启不丢
任何东西。站点间唯一的同步是交接口的 `PUT /internal/tail`。

**发号与封段的串行化。** 所有变更事务第一步都取
`pg_advisory_xact_lock(<常量>)`（`numbering._lock`）。advisory lock 是
**数据库级**的，所以：

- 同一库内「发号」和「封段」严格串行——要么发号先提交、封段读到并计入
  `ceiling`；要么封段先提交、等待中的发号看到 `sealed=1` 被拒。这正是
  「以封段时已入库的流水号为准，封段后旧库停发」。
- 两个库各自加锁，互不阻塞；断联时两端都能独立工作。
- `releases.serial` 是主键，是最后一道防重号保险；即便锁被绕过也不会重复插入。
- 隔离级别用 READ COMMITTED（锁已足够），避免 SERIALIZABLE 的 SSI 快照冲突风暴。
  仍保留 `db.is_retryable()` 对 40001/40P01 的重试。

**封段取的是数据而非计数器。** `ceiling = max(serial)`（限定在保留段内），没有
发过号则为 `lo-1`。因此「已入库」是唯一口径：客户端拿走号但没入库的不会占号，
并发写入提交了的必然被算进去。

**尾号交接是幂等 PUT。** 新库校验：尾号必须紧接 `ceiling+1`、落在保留段内、
不与本库已发号重叠、区间配置与旧库一致（不一致直接 409 拒绝）；同一尾号重复
投递返回 `already:true`，不同尾号返回冲突而不是覆盖。旧库收到回执再记录
`tail_ack`。任一端在任何一步崩溃，重试都安全。

**发号的幂等键。** `POST /api/releases` 接受 `client_ref` 或 `Idempotency-Key`；
未提供时服务端按请求生成（`X-Request-Id` 派生），保证服务端内部重试
（序列化失败 / 瞬时断库）不会为同一请求发两个号。客户端自己的 HTTP 重试应带
自己的 key，重放会返回原号并标记 `idempotent_replay: true`。幂等唯一键是
`(origin, client_ref)` 复合键：`origin="old"` 与默认的 `origin="new"` 是两个独立
命名空间，所以新旧站用过的同名 key 各自有效；旧站回执副本与迟到旧键都记入
`old` 命名空间，未标来源的请求始终走 `new` 命名空间（即新站原规则）。

**改投旧键的「待同步」闸门。** 新站收到 `origin="old"` 的请求时，先在 `old`
命名空间查回执：命中即返回原流水号/标题（纯本地读，旧站断联也能回）；未命中时
不立即发号，而是返回 `409 receipt_pending`。只有旧站封段且回执全部搬齐
（`receipt_sync.complete`）后才在新站为该键发一个号，发完即落入同一命名空间，
后续重试恒定返回这同一笔。这避免了在旧站可能已为该请求提交过流水号时撞单。

**回执分批同步。** 新站 `POST /api/sync/receipts?limit=1..100` 调旧站只读接口
`GET /internal/receipts` 按流水号升序拉一批，整批与游标推进在同一个持锁事务内
提交；游标（已搬最高旧号）落新站库，断联返回 503 且不推进，重启后续搬。对旧站的
HTTP 读取在本地写事务**之外**，等待旧站回包不占用新站咨询锁，因此正常发布与已
同步键重放不受影响。「搬齐」要求旧站回报封段、本批无更多数据、已搬行数等于旧站
提交总数三者同时成立，置持久完成位。

**断联语义。** 交接时对端不可达 → 封段**已提交**，接口返回 `503
handover_pending` 并附带待交付尾号；旧库此时已停发，新库继续发段外号。重连后
从旧库 `POST /api/handover` 或从新库 `POST /api/handover/retry`（拉模式）都能
完成交接，重复调用是 no-op。

**「封段后、新库收录前」窗口。** 演练专门覆盖：旧库封段、尾号未到新库、链路
不通时，新库仍照常发段外号；恢复后补交接，发号顺序与唯一性都不受影响。

### 2.2 HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 存活 + 数据库连通 |
| GET/POST | `/api/config` | 查看 / 设置总区间与预留前段（两端各设一次） |
| GET | `/api/status` | 计数、下一个可用号、封段/尾号/交接/回执同步状态 |
| POST | `/api/releases` | 新增样例发布记录并领取流水号（支持幂等键与 `origin` 来源标记） |
| GET | `/api/releases`, `/api/releases/{serial}` | 查看已入库记录（含 `origin` 来源） |
| GET | `/api/events` | 事件日志（配置/发号/封段/交接/回执同步） |
| POST | `/api/seal` | 旧库封段（按已入库最高号） |
| POST | `/api/handover` | 旧库：封段 + 交付尾号 + 记录回执（可重试） |
| POST | `/api/handover/retry` | 新库：拉取式重试交接 |
| GET | `/api/sync/status` | 新库：旧站回执同步进度（游标/已搬/封段/完成位） |
| POST | `/api/sync/receipts?limit=1..100` | 新库：从旧站拉取并落库一批回执（断联/重启可续） |
| GET | `/internal/receipts` | 旧库：只读分页返回已入库回执（旧库发号中也可调） |
| PUT | `/internal/tail` | 新库接收尾号（幂等） |
| PUT | `/internal/sealed` | 新库记录「旧库已封段但无尾号」 |
| POST | `/internal/ack` | 旧库记录回执 |

## 3. 运行

### 3.1 Docker Compose（主推）

```bash
docker compose up -d --build
# 旧库 http://localhost:8001/docs    新库 http://localhost:8002/docs
docker compose logs -f --tail=100
docker compose down          # 保留数据卷；docker compose down -v 清库
```

四个服务：`pg-old`、`pg-new`（各自独立数据卷）、`old`、`new`（各自只连自己的
库，`PEER_BASE_URL` 指向对方）。`restart: unless-stopped` 与 healthcheck 让
单实例重启/单库重启都可独立进行。

### 3.2 无 Docker 实验台

评测沙箱无 Docker，因此提供 `drills/labctl.py`：用 `pgserver` wheel（用户态
PostgreSQL 16）为每个站点起独立集群，再以 uvicorn 起两个真实实例，端口与
compose 一一对应：

```bash
python3 drills/labctl.py up        # 等价于 docker compose up -d
python3 drills/labctl.py down
python3 drills/labctl.py kill  new # 等价于 docker compose kill new（硬断）
python3 drills/labctl.py start new
python3 drills/labctl.py kill-pg old && python3 drills/labctl.py start-pg old
python3 drills/labctl.py restart old
```

依赖：`pip install -r requirements-dev.txt`（含 `pgserver`、`pytest`）。

### 3.3 测试与演练

```bash
python3 -m pytest                    # 33 个端到端用例，约 70s
python3 drills/run_drills.py --lab   # 断联/封段/重启/回执同步 演练，80 项检查
python3 drills/run_drills.py         # 对 docker compose 部署（默认端口 8001/8002）
```

`run_drills.py` 每个演练都从空号段开始（`--keep` 可共用号段），最后在**有数据**
的号段上核对跨库唯一性。最近一次完整演练的记录见
[`drills/sample_run.txt`](drills/sample_run.txt)。

## 4. 实测结果

环境：Debian 12 / Python 3.11 / PostgreSQL 16.2（pgserver），两个 uvicorn 实例，
`lo=1000 hi=1099 reserve=50`（新功能测试用 `2000..2099`）。

### 4.1 测试套件

```
$ python3 -m pytest
33 passed in 68.70s
```

`test_numbering.py`（19 个）覆盖：双端发号、断联双端各自发号、封段口径、封段与
并发写交错、完整交接、封段后交付失败再重连、封段后未收录窗口、任一端重启后重试、
重启后尾号续发、号段耗尽拒绝、幂等键、reserve=0、reserve=全长、两端区间不一致拒绝
交接、无尾号封段通知、段外号与尾号交错不重号、事件日志、`/docs` 与 OpenAPI 可访问。

`test_receipt_sync.py`（14 个）覆盖：同名键按 origin 各自有效、未标来源沿用新站
原规则、`origin=old` 缺键被拒、回执分批落库且重放返回原流水号/标题、批次 1..100
边界、未同步旧键的 `receipt_pending` 闸门与封段搬齐后发号且重试同笔、慢同步不阻塞
正常发布与已同步重放、断联 503 保游标、重启后从落库游标续搬、旧站发号中同步、
封段交接后迟到旧键取尾号、角色守卫、事件日志、status 同步视图。

另外单独验证了**旧版 schema 升级迁移**：手工构造无 `origin`、带单列
`client_ref UNIQUE` 的旧库，运行 `init_schema` 后自动加列、旧站历史行归为
`origin='old'`、删除单列约束并建立 `(origin, client_ref)` 复合唯一索引，重复执行
幂等，迁移后同名键可在两个 origin 下各存一笔。

### 4.2 演练脚本

```
$ python3 drills/run_drills.py --lab
...
80/80 checks passed
```

Drill 7（回执同步与改投，节选自实测）：

| 场景 | 实际结果 |
| --- | --- |
| 同名键两端各发一笔 | 旧站 `same-name-key`→1000；新站同名键→1050，重试各自沿用本命名空间原号 |
| 分批同步（limit=3） | 首批插入 3 行、游标 1002、`has_more=true`；`limit=0/101` 返回 422 |
| 未同步旧键 | `409 receipt_pending`，不发号 |
| 旧站断联时重放已同步键 | 返回原流水号与原标题、`idempotent_replay=true` |
| 旧站断联时点同步 | `503 sync_peer_unavailable`，`last_synced_serial=1002` 游标不动 |
| 断联期间新站本地发布 | 正常 201，`origin=new`，不被同步阻塞 |
| 新站重启后续搬 | 游标/已搬条数从 PostgreSQL 恢复，剩余 5 行一次搬齐 |
| 封段后再同步 | `sealed=true, complete=true`，闸门打开 |
| 被挂起旧键发号与重试 | 首次分配 1052，重试返回同一笔（同号同标题、replay=true） |

Drill 1–6（区间/断联/封段/交接/重启，关键实测输出）：

| 场景 | 实际结果 |
| --- | --- |
| 链路正常 | 旧库 1000,1001,1002；新库 1050,1051 |
| 断开新库，旧库发号 | 1003,1004,1005（从低到高用预留号） |
| 断开旧库，新库发号 | 1052,1053,1054（段外号） |
| 60 并发发号 + 同时封段 | 21 个 201 全部入库，`ceiling=1020` 恰为最高已入库号，尾号 1021..1049，其余 409，封段后再发 409 |
| 封段时新库断联 | `503 handover_pending`，`ceiling=999`，尾号 1000..1049 待交付；旧库此后 409 |
| 新库恢复但尾号未到 | 继续发段外号（按当时 `next_serial` 起连续两个） |
| 重连后重试交接 | 200 delivered，新库记录尾号 1000..1049 |
| 新库发尾号 | 1000,1001（尾号优先），之后继续段外 |
| 重复交接 | 两个方向均 `already:true`（no-op） |
| 旧库硬重启后 | 封段位/尾号/待办保留，重试交接成功 |
| 交接后重试（两个方向） | 均返回 `already:true` |
| 跨库核对（在已写入数据的号段上） | 旧库 3 行、新库 6 行，各自无重复，交集为空 |
| 新库重启后 | 从尾号 1000 继续发，不重号 |
| 跨库核对 | 两库各自无重复、交集为空、总数=去重数、旧库号 ≤ ceiling、全部在区间内 |

### 4.3 并发实测（手动）

40 并发对同一站点发号 80 次，同时封段：70 个 201、10 个 409，已发号连续
1..70 无洞、无重复，`ceiling=70`，封段后再发 409。

## 5. 余项 / 已知限制

- **区间一旦配置不可改**（除非清库）：中途改 `lo/hi/reserve` 会让已发号失效，
  因此只允许相同配置的幂等重放。生产上应把配置视为一次性迁移声明。
- **交接依赖旧库可访问**：拉模式重试要求旧库在线；若旧库永久损坏，需要人工
  从备份恢复其 `releases` 后再交接（协议本身不提供跨库共识）。
- **没有做站点间强一致复制**：这是有意的——两端各自独立发号是需求，跨库唯一
  性由「区间不相交」保证，而不是由数据库复制保证。回执同步是显式拉取的副本，
  同一流水号在两库各存一份是设计使然，并非重复发号；唯一性核对只针对新站实际
  分配的号。
- **改投旧键的闸门依赖一次封段后的同步确认**：旧站未封段、或回执未搬齐时，
  `origin="old"` 的未知键一律 `receipt_pending`，协议不允许在仍可能撞单时发号；
  客户端需在同步 `complete` 后重试。已同步键的重放不受影响，断联也能返回。
- **同步是值班员/客户端显式分批触发，不是后台自动任务**：每批上限 100 行；需要
  无人值守时可由外部定时器周期性调用 `POST /api/sync/receipts`，接口本身已幂等、
  可续传。`/internal/receipts` 的 `delay` 参数仅在 `GSNS_TEST_HOOKS=1` 时生效，
  供测试验证「等待期间不阻塞」，生产环境自动忽略。
- **事件日志与状态表无清理策略**：长期运行需加归档；`releases` 需按业务归档。
- **鉴权**：`/internal/*` 交接与回执接口未加认证，生产需放在内网或加 mTLS/token。
- **单库高可用**：compose 用单实例 PostgreSQL；生产应换托管/主备，协议不受影响。
- 沙箱内无法运行 Docker，因此 compose 只做了结构与配置校验；实际进程级演练
  用等价的 `labctl.py` 完成（同样是两个独立 PostgreSQL + 两个独立进程）。
