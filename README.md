# 持久化转码队列 (transcode-queue)

一台转码机上多个工作进程共享固定数量的编码通道。队列服务持久化任务、发放租约；
工作进程并发领任务、续租、提交结果。**通道数由内核强制，任何时刻都不会超过配置上限**，
即使旧执行挂死、工作进程失联或队列服务被强制重启。

```
提交方 ──HTTP──▶ 队列服务 (SQLite, 租约, 回收器)
                   │  claim / heartbeat / complete
                   ▼
              工作进程 ×N ──spawn(独立进程组)──▶ channel-guard ──▶ 转码夹具
                                                    │
                                         占一个内核通道槽位 (抽象 UNIX socket)
```

## 快速开始

需要 Node.js ≥ 22.5（使用内置 `node:sqlite`）和 Linux（通道槽位基于抽象命名空间 UNIX socket）。
实测于 Node.js 22.23。整套测试约 18 秒，`npm test` 一条命令完成类型检查并启动全部真实进程。

```bash
npm install
npm test          # 类型检查 + 全部集成测试（约 40 秒，一次命令启动全部真实进程）
```

单独启动组件（首次启动后，令牌在 `$TQ_DATA_DIR/credentials.json`）：

```bash
# 终端 1：队列服务
TQ_CHANNELS=2 npm start

# 读取工作端令牌
export TQ_WORKER_TOKEN=$(node -e "console.log(require('./.data/credentials.json').worker[0])")
export TQ_SUBMITTER_TOKEN=$(node -e "console.log(require('./.data/credentials.json').submitter[0])")

# 终端 2：工作进程（可开多个）
TQ_CHANNELS=2 TQ_SERVICE_URL=http://127.0.0.1:8787 npm run worker

# 提交任务（提交方令牌）
curl -s -X POST localhost:8787/tasks \
  -H "authorization: Bearer $TQ_SUBMITTER_TOKEN" -H 'content-type: application/json' \
  -d '{"source":"s3://clips/a.mp4","clipId":"a","simulation":{"durationMs":800}}'

# 查询状态 / 最终结果（任一角色令牌均可）
curl -s -H "authorization: Bearer $TQ_SUBMITTER_TOKEN" localhost:8787/tasks/<taskId>
curl -s -H "authorization: Bearer $TQ_SUBMITTER_TOKEN" localhost:8787/stats
```

## 接口

所有接口都要求 `Authorization: Bearer <token>`，令牌按角色隔离（健康检查 `/health` 例外）：

- **提交方令牌（submitter）**：只能提交任务、取消排队任务、查询状态与结果。
- **工作端令牌（worker）**：只能领取（`/claims`）和登记/续租/提交尝试（`/attempts/*`）。
- 读接口（`/stats`、`/config`、`GET /tasks*`）两种角色都可访问。
- 缺令牌/无法识别 → `401`；令牌角色与接口不符 → `403`。比较使用恒定时间算法。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/tasks` | 提交片段（submitter）。`source` 必填；可选 `clipId`、`profile`、`maxAttempts`(1–10)、`clientRequestId`（幂等键）、`simulation` |
| `GET` | `/tasks?state=&limit=` | 列出任务（`state`: `queued/running/succeeded/failed/cancelled`） |
| `GET` | `/tasks/:id` | 任务状态与最终结果（`result` 仅在成功后有值） |
| `GET` | `/tasks/:id/attempts` | 所有尝试：状态、工作了进程、租约到期、占用通道号、进程身份 |
| `GET` | `/tasks/:id/events` | 任务事件流（提交、领取、占槽、过期回收、完成…） |
| `DELETE` | `/tasks/:id` | 取消仍在排队的任务（submitter） |
| `GET` | `/stats` | 通道占用、队列计数、接手次数、峰值并发 |
| `GET` | `/config` | 服务端生效的通道数、租约参数、夹具日志路径（永不回显令牌） |
| `POST` | `/claims` | **受信工作端用（worker）**：`{workerId}`，原子领取；`{"claim":null,"reason":"no_channel"|"no_task"}` |
| `POST` | `/attempts/:id/started` | 工作端/守卫登记进程组身份（worker），拿到通道后补登槽位 |
| `POST` | `/attempts/:id/heartbeat` | 续租，返回新的到期时间（worker） |
| `POST` | `/attempts/:id/complete` | 提交结果（worker）；**租约必须有效且是当前尝试**，否则 `409` |
| `POST` | `/attempts/:id/fail` | 报告失败（worker） |
| `POST` | `/attempts/:id/release` | 未占槽即放弃，归还任务且不消耗尝试预算（worker） |
| `POST` | `/attempts/:id/lease` | 查询租约是否仍有效（worker） |

提交示例：

```jsonc
{
  "source": "s3://clips/a.mp4",
  "clipId": "a",
  "profile": "hevc-1080p",
  "clientRequestId": "upload-42",          // 相同键重复提交返回同一任务
  "maxAttempts": 3,
  "simulation": {
    "mode": "normal",                       // normal | hang | fail
    "durationMs": 800,
    "hangOnAttempts": [1]                   // 仅这些尝试挂起，其余正常
  }
}
```

## 设计要点

**通道上限是内核约束，不是计数器。** 每个编码通道对应一个已绑定的抽象命名空间 UNIX
socket（`\0tq.<scope>.<n>`）。`bind()` 是原子操作，两个进程不可能同时持有同一槽位；
持有进程无论怎么死（包括 `SIGKILL`），内核立刻释放名字。因此不存在“账本说有 2 个空闲、
实际有 3 个进程在编码”的窗口，重启也不会丢账。`/stats` 的占用数直接读 `/proc/net/unix`。

**占槽发生在守卫进程里，不在工作进程里。** 工作进程为每个领到的任务派生一个
`channel-guard`（`detached`，独立进程组），守卫先把自己登记为可回收对象，再占槽，
然后托管转码夹具。租约只由工作进程续；工作进程一旦失联，租约到期，队列服务按登记的
进程组 + 内核启动时间（`/proc/<pid>/stat` 第 22 字段，防 PID 复用）整组 `SIGKILL`。
守卫和夹具一起死，槽位随之在内核中释放，队列立即可以继续派活——即使旧执行一直挂起。

**只有租约有效才能完成。** 租约令牌只以 SHA-256 哈希入库，明文只在领取响应里出现一次。
完成请求校验：令牌哈希匹配、尝试状态仍为 `running`、租约未过期、该尝试是任务的
`current_attempt_id`。过期尝试即便带着真实令牌、带着正确结果，也只能得到 `409`。
尝试编号单调递增（`attempt_seq`），释放后再领取不会撞唯一约束。

**登记只接受本次尝试真正启动的进程，且不可替换。** HTTP 角色隔离先把提交方挡在
`/claims` 与 `/attempts/*` 之外；拿到工作端令牌后，登记仍要通过服务端的 `/proc` 事实核验：

- 进程必须存在、PID 与内核启动时间（`/proc/<pid>/stat` 第 22 字段）完全一致，且属于声明的进程组；
- 该进程的祖先链上必须有一个真正的队列工作进程（`worker.ts`），因此无法登记别的租户/别的尝试的 PID；
- 补登槽位时，抽象 socket 的实际属主（`/proc/net/unix` inode 与 `/proc/<pid>/fd` 关联）必须就是登记的守卫进程。

进程组绑定是**不可变**的：同一尝试重复登记相同身份是幂等的（网络重试安全），但任何不同的
PID/PGID/启动时间都会得到 `409 conflict`，重复登记永远不能替换已绑定的进程；一个进程组也
不能同时绑定到两个存活尝试。

**回收先过安全门，再发信号。** 回收在数据库里把尝试作废、让任务继续流转之后，才考虑杀进程；
真正 `SIGKILL` 前还要同时满足：组首进程的内核启动时间与登记值一致（PID 被复用即拒绝）、且没有
其它存活尝试绑定同一进程组。任何一项不满足就**抑制信号**（事件记 `reaper_kill_suppressed`），
但尝试照常关闭、队列照常继续，因此既不会误杀无关进程，也不会误伤其它有效尝试。

**重启恢复。** 所有状态在 SQLite（WAL + `synchronous=FULL`）里，完成与结果在同一事务提交。
强制重启后：已确认结果可查；仍在运行且租约未过期的尝试由同一工作进程继续并提交；
租约已过期的尝试在服务启动时立刻被回收、杀进程、放通道。工作进程与守卫不受服务重启影响——
守卫遇到服务不可达会重试等待，而不是把转码判死。**角色令牌同样持久化**：未显式配置时，首次
启动生成的令牌写入数据目录下的 `credentials.json`（权限 0600），重启后工作进程手里的令牌继续
有效，无需重新分发；显式设置 `TQ_SUBMITTER_TOKENS` / `TQ_WORKER_TOKENS` 则以环境变量为准。

**并发与单实例。** 领取事务用 `BEGIN IMMEDIATE`；准入判断同时参考内核实际占槽数与
“已领取但尚未占槽”的尝试数，多个工作进程并发抢任务不会超订。服务启动时绑定
`\0tq-lock.<db路径>`，第二个实例会以退出码 2 拒绝启动。

## 配置

| 环境变量 | 默认 | 说明 |
| --- | --- | --- |
| `TQ_CHANNELS` | `2` | 编码通道上限（硬上限） |
| `TQ_CHANNEL_SCOPE` | `tq-<channels>` | 占槽域；同机所有服务/工作进程必须一致 |
| `TQ_LEASE_TTL_MS` | `1500` | 租约有效期 |
| `TQ_HEARTBEAT_MS` | `ttl/4` | 续租间隔，必须 ≤ TTL/2 |
| `TQ_RECLAIM_INTERVAL_MS` | `250` | 过期扫描间隔 |
| `TQ_DATA_DIR` | `./.data` | 数据目录（SQLite、任务工作目录、夹具日志） |
| `TQ_DB_PATH` | `<data>/queue.sqlite` | SQLite 路径 |
| `TQ_FIXTURE_JOURNAL` | `<data>/fixture-journal.jsonl` | 夹具进程独立日志（测试据此核实真实进程） |
| `TQ_HOST` / `TQ_PORT` | `127.0.0.1` / `8787` | 监听地址 |
| `TQ_WORKER_ID` | 自动 | 工作进程标识 |
| `TQ_KILL_GUARDS_ON_EXIT` | `1` | 工作进程收到 SIGTERM/SIGINT 时是否一并结束自己的守卫；设为 `0` 则优雅退出时让转码继续跑（模拟工作进程失联，由租约到期回收） |
| `TQ_POLL_MS` | `80` | 空闲轮询间隔 |
| `TQ_LOG_LEVEL` | `info` | `debug/info/warn/error/silent` |
| `TQ_SUBMITTER_TOKENS` | 自动生成 | 提交方 Bearer 令牌，逗号分隔；设置后不读取凭据文件 |
| `TQ_WORKER_TOKENS` | 自动生成 | 受信工作端 Bearer 令牌，逗号分隔；设置后不读取凭据文件 |
| `TQ_CREDENTIALS_FILE` | `<data>/credentials.json` | 自动生成令牌的持久化文件（0600），保证重启后令牌不变 |
| `TQ_WORKER_TOKEN` | 空 | 工作进程/守卫对外请求时出示的 Bearer 令牌（取自工作端令牌） |

## 转码模拟夹具

`src/fixture/transcode.ts` 是独立进程，由守卫在通道持有期间启动，覆盖三种情况：

- **正常完成**：编码 `durationMs` 后写 `result.json`（含 checksum、帧数、字节数）并退出 0。
- **挂起**：忽略 `SIGTERM`/`SIGINT` 永久阻塞，只有整组 `SIGKILL` 能终止——用来证明挂死的执行仍会被收回通道。
- **工作进程退出后转码仍在运行**：夹具的生命周期绑定守卫而非工作进程；工作进程被 `SIGKILL` 后夹具继续占用通道，直到租约到期被回收器杀死。

夹具把 `started / encoding / hanging / completed` 等事件追加到期刊文件，
测试据此在数据库之外独立核实进程确实启动、确实在挂起、确实被杀死。

## 测试覆盖

`npm test` 启动真实的服务、多个工作进程、守卫与夹具进程，只通过 HTTP 观察，
并用 `/proc` 与夹具期刊作为独立事实来源：

- 正常完成、结果落盘、幂等提交、确认结果在强制重启后可查
- 租约有效时跨重启继续；租约过期后尝试被作废、任务被接手
- 挂起执行占满全部通道时，后续任务排队；工作进程死后通道仍被占用；租约到期后进程组被杀、通道释放、任务由另一工作进程接手并成功
- 通道占用采样峰值（`/proc/net/unix`）从不超过配置上限
- 伪造令牌、过期令牌、重复完成、释放不消耗预算等租约语义
- 多工作进程并发抢 8 个任务：每个只执行一次、无重复赢家、无浪费尝试
- 单通道下严格串行、FIFO、参数校验、排队任务取消
- 进程身份防护：启动时间不匹配时拒绝发信号（防 PID 复用误杀）
- 守卫在服务不可达期间等待而非判死；服务恢复后继续占槽并产出结果
- HTTP 角色隔离：无令牌/伪令牌 401、角色越权 403，且令牌不经过 `/config` 泄露
- 进程/槽位归属：拒绝登记非本工作进程启动的 PID；重复登记不能替换已绑定进程
- 回收安全门：PID 复用（启动时间不符）时抑制信号，无关进程存活而队列继续流转
- 强制重启后角色令牌与有效租约仍然有效，原尝试可续租并提交唯一结果

## 目录

```
src/
  index.ts          服务入口（单实例锁）
  service.ts        HTTP API、准入、授权边界、回收循环
  auth.ts           Bearer 令牌认证与角色授权（submitter / worker）
  registration.ts   进程归属与槽位属主的 /proc 事实核验
  db.ts             SQLite 持久化、不可变进程绑定与租约事务
  worker.ts         工作进程（领取/续租/提交）
  channel-guard.ts  每尝试一个、独立进程组、占槽并托管夹具
  seats.ts          内核通道槽位（抽象 UNIX socket）
  process.ts        /proc 身份校验、socket 属主发现、进程组信号
  config.ts         配置与角色令牌的持久化
  types.ts          公共类型
  fixture/transcode.ts  转码模拟夹具
test/
  integration.ts    端到端测试
  harness.ts        进程编排与观测工具
  assert.ts         检查表输出
```
