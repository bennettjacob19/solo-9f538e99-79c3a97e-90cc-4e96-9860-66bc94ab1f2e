# 跨机房迁库流水号（GSNS）

两个**可独立重启**的 FastAPI 实例，各连一套独立 PostgreSQL：旧库（`old`，控制端）
与新库（`new`，接收端）。迁库期间两端都要登记发布、流水号只能发一次，本工程用
「总区间 + 旧库连续预留前段 + 封段后把未用尾号交给新库」的协议实现。

- 操作面板：`/docs`（纯本地 HTML/JS，无外网依赖）
- 原始 OpenAPI：`/openapi.json`；Swagger UI：`/swagger`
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

## 2. 实现

```
app/
  db.py            SQLAlchemy Core、schema、事务/重试辅助、事件日志
  numbering.py     编号协议（配置 / 发号 / 封段 / 收尾号 / 幂等）
  negative_cache.py 新站 GET 404 进程内负缓存（TTL + 容量上限 + epoch 准入）
  instance_app.py  FastAPI 应用工厂 + HTTP 交接 + 中间件
  docs.html        /docs 操作面板（内联 CSS/JS）
  ui.py            /docs 渲染
drills/
  labctl.py        无 Docker 环境下的两套 PostgreSQL + 两个 uvicorn 实验台
  run_drills.py    断联 / 封段 / 重启 演练（可跑 compose 或 lab）
  demo_negative_cache.py 经原 HTTP API 演示 404 负缓存（compose 或 lab）
tests/
  harness.py       进程内起两套真实 PG + 两个真实 uvicorn
  test_numbering.py 19 个端到端用例
  test_negative_cache_unit.py 负缓存单元测试（假时钟，确定性 TTL/LRU/并发）
  test_negative_cache_api.py 负缓存端到端测试（查库次数/慢查交错/出错/容量）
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
自己的 key，重放会返回原号并标记 `idempotent_replay: true`。

**新站 GET 的 404 负缓存。** 值班员等一笔发布入库时会反复查同一个未发流水号，
每次都打主键查询。新站（接收端，单进程单 worker 部署）在进程内为
`GET /api/releases/{serial}` 加了一个只缓存 **404** 的短 TTL 负缓存
（`app/negative_cache.py`）：

- 命中缓存直接回 404，不读 `releases` 表；响应头 `X-Negative-Cache: HIT` 标识，
  首次未命中回库为 `MISS`，查询期间有发号提交导致 404 不应缓存时为 `STALE`。
  响应体与状态码与原接口完全一致。
- 每次发号事务**提交后**，进程内单调递增的 epoch 加一，并显式弹出刚发出的号。
  epoch 只用于**准入**：一次查询在取快照前记下 epoch，返回 404 准备入缓存时若
  epoch 已变，说明查询期间有发号提交，这条「迟到 404」被拒绝入缓存（`STALE`），
  下一次请求回库即可看到已提交的发布。
- 发其他号不会让无关流水号的缓存失效：已缓存的其他号只受自身 TTL 约束
  （它们确实仍不存在），所以「发出别的号，这条缓存仍可用」。
- 容量有硬上限（默认 4096，LRU 淘汰）+ TTL（默认 2 秒），可经环境变量
  `NEGATIVE_CACHE_TTL` / `NEGATIVE_CACHE_MAX_ENTRIES` 调整，任一置 0 即关闭。
- 只缓存负结果；查到行永远回库，不存在正结果陈旧问题。查库抛错不缓存、不转换，
  仍走原有 `OperationalError` 处理器返回 503 `database_unavailable`。
- 正确性依赖「一站一进程、所有写都经过本进程」这一部署约束（见 Dockerfile 的
  单 uvicorn worker）。旧站不启用该缓存，行为不变。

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
| GET | `/api/status` | 计数、下一个可用号、封段/尾号/交接状态 |
| POST | `/api/releases` | 新增样例发布记录并领取流水号（支持幂等键） |
| GET | `/api/releases`, `/api/releases/{serial}` | 查看已入库记录 |
| GET | `/api/events` | 事件日志（配置/发号/封段/交接） |
| POST | `/api/seal` | 旧库封段（按已入库最高号） |
| POST | `/api/handover` | 旧库：封段 + 交付尾号 + 记录回执（可重试） |
| POST | `/api/handover/retry` | 新库：拉取式重试交接 |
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
python3 -m pytest                    # 38 个用例（19 编号 + 10 负缓存单元 + 9 负缓存端到端）
python3 drills/run_drills.py --lab   # 断联/封段/重启演练，54 项检查
python3 drills/run_drills.py         # 对 docker compose 部署（默认端口 8001/8002）
python3 drills/demo_negative_cache.py --lab   # 404 负缓存原 API 演示（compose 去掉 --lab）
```

`run_drills.py` 每个演练都从空号段开始（`--keep` 可共用号段），最后在**有数据**
的号段上核对跨库唯一性。最近一次完整演练的记录见
[`drills/sample_run.txt`](drills/sample_run.txt)。

## 4. 实测结果

环境：Debian 12 / Python 3.11 / PostgreSQL 16.2（pgserver），两个 uvicorn 实例，
`lo=1000 hi=1099 reserve=50`。

### 4.1 测试套件

```
$ python3 -m pytest
38 passed in 53.43s
```

覆盖：双端发号、断联双端各自发号、封段口径、封段与并发写交错、
完整交接、封段后交付失败再重连、封段后未收录窗口、任一端重启后重试、
重启后尾号续发、号段耗尽拒绝、幂等键、reserve=0、reserve=全长、
两端区间不一致拒绝交接、无尾号封段通知、段外号与尾号交错不重号、
事件日志、`/docs` 与 OpenAPI 可访问；以及 404 负缓存的 TTL/LRU/并发单元
行为，和查库次数、发其他号缓存仍可用、提交后可见（含后到尾号）、
慢查与发号交错不污染缓存、查库出错仍报 503、容量上限、旧站不启用等端到端行为。

### 4.1.1 404 负缓存实测（lab 两进程两库，等价 compose 布线）

`drills/demo_negative_cache.py --lab` 全部检查通过；另以 SQLAlchemy 游标事件
精确计数（不依赖 pg_stat 异步刷新）实测：

| 场景 | 实测结果 |
| --- | --- |
| 1 秒内连查同一未发号 10 次 | 1 次 `MISS` + 9 次 `HIT`，耗时约 30ms，`releases` 表**只读 1 次** |
| 发出另一个号 | 被查号的 404 仍 `HIT`（缓存可用）；刚发出的号立即 200，绝不回缓存 404 |
| 发号事务提交后新请求 | 该号返回 200；用后到尾号发号同样立即可见 |
| 慢查（快照在提交前）与发号交错 | 发号约 27~30ms 完成、不等待慢查；迟到 404 标 `STALE` 不入缓存；其后请求 200 |
| 停掉新库后查询 | 返回 503 `database_unavailable`，错误不被缓存；库恢复后回到 404/200 原语义 |
| 容量上限 | 超过 `NEGATIVE_CACHE_MAX_ENTRIES` 后 LRU 淘汰，条目数恒等于上限 |
| TTL 到期 | 约 2s 后旧 404 失效，下次请求重新回库（`MISS`） |

### 4.2 演练脚本

```
$ python3 drills/run_drills.py --lab
...
54/54 checks passed
```

关键实测输出（来自演练）：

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
  性由「区间不相交」保证，而不是由数据库复制保证。
- **事件日志与状态表无清理策略**：长期运行需加归档；`releases` 需按业务归档。
- **鉴权**：`/internal/*` 交接接口未加认证，生产需放在内网或加 mTLS/token。
- **单库高可用**：compose 用单实例 PostgreSQL；生产应换托管/主备，协议不受影响。
- 沙箱内无法运行 Docker，因此 compose 只做了结构与配置校验；实际进程级演练
  用等价的 `labctl.py` 完成（同样是两个独立 PostgreSQL + 两个独立进程）。
- **404 负缓存是进程内的**：其正确性依赖单 worker 单进程、且本站数据库的写
  都经过该进程。若将来把同一站点扩成多进程/多 worker，或允许从旁路直接写库，
  进程内缓存无法感知这些提交，需要改为共享失效（如 PG LISTEN/NOTIFY）或直接
  关闭（`NEGATIVE_CACHE_TTL=0`）；TTL 只是把这种拓扑下的陈旧窗口限制在秒级。
