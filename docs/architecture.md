# tasklane 整体架构、模块与核心功能

本文基于 `0.2.0` 源码说明 tasklane 的分层结构、调度机制、资源账本、通信协议与验证入口。

tasklane 是零运行时依赖的 TypeScript 任务运行时，在浏览器 Web Worker 和 Node.js `worker_threads` 上提供统一的执行与资源管理模型。调用线程负责调度、预算准入与生命周期管理，Worker 执行业务计算；每个物理 Worker 同时只运行一个物理任务。

## 1. 整体结构与源码模块

```mermaid
flowchart TB
  subgraph Main[调用线程]
    App[应用：地图 / 文档 / 数据集]
    Scope[RuntimeScope：业务生命周期]
    Session[WorkerSession / SessionGroup：状态与路由]
    Runtime[WorkerRuntime：准入与生命周期协调]
    Scheduler[Scheduler：优先级 / 公平 / 阻塞唤醒]
    Budget[BudgetLedger：资源额度]
    Pool[Pool / Slot：Worker 容量与状态]
    Lease[ResultLease：消费与释放]
    App --> Scope
    Scope --> Runtime
    Scope --> Session --> Runtime
    Runtime --> Scheduler
    Runtime --> Budget
    Runtime --> Pool
    Lease --> App
    Lease -->|归还结果额度| Budget
  end
  Transport[浏览器 / Node 适配器：版本化协议与 Packet]
  subgraph Worker[Worker 线程]
    Host[Host serve：握手 / 请求 / 取消 / 清理]
    Handler[业务 TaskHandler]
    Context[HostContext：signal / checkpoint / progress / scratch]
    Cache[CacheStore：LRU / pinned / 不透明资源]
    Host --> Handler
    Handler --> Context
    Handler --> Cache
  end
  Pool <-->|消息与显式 transfer| Transport
  Transport <--> Host
  Runtime -->|成功结果| Lease
```

### 源码模块

| 模块 | 源码 | 职责 |
| --- | --- | --- |
| 公共契约与入口 | [index.ts](../src/index.ts)、[types.ts](../src/types.ts) | 导出 Runtime、任务类型、预算、句柄、租约与消费工具；通过任务目录关联输入输出类型 |
| Runtime 编排 | [runtime/runtime.ts](../src/runtime/runtime.ts) | 实现 `WorkerRuntime`、`RuntimeScope`、`WorkerSession`、`SessionGroup`；协调准入、Worker 创建、任务状态、维护与关闭 |
| 调度器 | [runtime/scheduler.ts](../src/runtime/scheduler.ts) | 按通道、组与优先级维护索引堆；处理组公平性、可选老化与阻塞依赖唤醒 |
| Worker 执行端 | [host.ts](../src/host.ts) | `serve()` 注册处理函数、构造 `HostContext`、校验输出，处理取消、进度确认与缓存清理 |
| 平台适配 | [adapters/browser.ts](../src/adapters/browser.ts)、[adapters/node.ts](../src/adapters/node.ts) | 将平台 Worker 包装为 `WorkerEndpoint` / `MessagePortLike`，统一消息、故障与终止接口 |
| 消息协议 | [protocol.ts](../src/protocol.ts) | 定义握手、请求、响应、取消、Scope 释放与缓存维护消息；校验协议标识、版本与 `epoch` |
| 数据编码与所有权 | [packet.ts](../src/packet.ts)、[binary.ts](../src/binary.ts)、[prepared-output.ts](../src/prepared-output.ts) | 对象图与二进制编解码、协议字节计量、Blob 限额与 transfer 校验、复用已准备输出编码 |
| 预算账本 | [resources/budget.ts](../src/resources/budget.ts) | 校验、预留、归还五类额度，记录峰值并执行交互类别预算保护 |
| 结果与常驻租约 | [resources/lease.ts](../src/resources/lease.ts)、[resources/resident.ts](../src/resources/resident.ts) | 结果延迟解码与释放；独立生命周期资源的额度申请、调整与归还 |
| Worker 资源 | [resources/cache.ts](../src/resources/cache.ts)、[resources/scratch.ts](../src/resources/scratch.ts) | 缓存命名空间、LRU、固定条目、不透明资源及异步 disposer；任务临时缓冲区 arena |
| 资源遥测 | [resources/telemetry.ts](../src/resources/telemetry.ts) | 校验资源缓存快照，维护命中、未命中、驱逐与回收计数 |
| 分块消费 | [iterate-results.ts](../src/iterate-results.ts)、[sized-results.ts](../src/sized-results.ts)、[sized-source.ts](../src/sized-source.ts) | 拉取式消费、逐块租约释放，以及先描述大小再预留生成的两阶段处理 |
| 错误与辅助 | [errors.ts](../src/errors.ts)、[remote-error.ts](../src/remote-error.ts)、[progress.ts](../src/progress.ts)、[yield.ts](../src/yield.ts)、[runtime/deferred.ts](../src/runtime/deferred.ts) | 统一错误、远端错误编码、进度校验、事件循环让出与内部 Promise 通知 |
| 测试适配 | [testing.ts](../src/testing.ts) | `createLoopback()` 提供同线程消息回环，保留真实 `structuredClone` / transfer 语义并支持故障注入 |

准入、亲和性注册、Pool / Slot 与运行统计集中在 `runtime.ts` 内协调，不拆分为独立进程或服务。

### 四个公共入口

| 入口 | 使用位置 | 主要能力 |
| --- | --- | --- |
| `@mapseekai/tasklane` | 调用线程 | Runtime、浏览器 Worker 工厂、类型、计量、transfer、结果消费与迭代 |
| `@mapseekai/tasklane/host` | Worker 内 | `serve`、`output`、`browserHost`、Host 类型、`createSizedResultSource` |
| `@mapseekai/tasklane/node` | Node 调用线程或 Worker | `nodeWorker`、`nodeEndpoint`、`nodeHost`；隔离 Node 专属依赖 |
| `@mapseekai/tasklane/testing` | 测试 | `createLoopback` |

## 2. Runtime、Scope 与任务执行链路

`WorkerRuntime` 统一管理多个 Worker Pool 与全局预算；`Scope` 划分业务所有权（支持嵌套子 Scope），隔离各自的任务、结果租约、常驻租约、Session 与 Worker 缓存命名空间。推荐由应用持有单一 Runtime，各业务模块只销毁自己的 Scope。

任务执行分为排队与准入两阶段：入队仅保存轻量描述，满足活跃槽位、Worker Slot、三类任务预算与结果租约名额后才进入执行。

1. 调用方通过 Scope、Session 或 SessionGroup 提交任务与预算，立即获得 `TaskHandle`。
2. Runtime 校验参数并登记；Scheduler 按优先级、组公平性与通道顺序挑选候选。
3. Runtime 检查 Worker、并发、预算与租约名额并预留额度；必要时启动 Worker 完成 `hello / ready` 握手。
4. 调用线程构造输入、编码为 Packet 并校验字节上限，通过 `request` 发送（仅显式列出的 `transfer` 转移所有权）。
5. Host 解码输入并执行 handler；handler 通过 `HostContext` 响应取消、上报进度、访问缓存与分配临时缓冲区。
6. Host 校验并回传结果；Runtime 结束物理任务，归还输入与暂存额度，将输出额度移交 `ResultLease`。
7. 消费者首次读取 `lease.value` 时解码结果；调用 `release()` 归还输出额度并唤醒阻塞任务。

| 输入准备方式 | 执行位置 | Worker 占用 | 适用工作 |
| --- | --- | --- | --- |
| `enqueue` + `prepare` | 调用线程，同步 | 已绑定 Worker，占 active 槽位 | 小型参数组装、任务自有缓冲区构造 |
| `enqueuePrepared` + `prepareAsync` | 调用线程，可异步 | 准备阶段未绑定 Worker | 文件读取、网络拉取等异步 I/O |

`enqueuePrepared` 在调用 `prepareAsync` 前预留任务预算与 `preparationScratchBytes`，受 `maxPreparingTasks`（默认 2）约束。CPU 密集计算应放进 Worker handler，异步函数中的同步计算仍会阻塞调用线程。

## 3. 优先级、公平调度与阻塞索引

支持三级优先级：`interactive`（当前视口与实时交互）、`foreground`（用户主动触发的分析/导入导出，默认）、`background`（预取与后台缓存构建）。

- **优先级策略**：默认 `strict`（可准入的 `interactive` 始终优先）；显式设为 `ageing` 才随等待时间跨级提升。两者均不抢占执行中的任务。
- **组公平性**：按优先级、Scope/group、Pool/Session 通道维护 FIFO 索引堆。空闲组历史有界保留（默认 4096），新组以当前服务时钟初始化，流式补充沿用历史。
- **预算防饥饿**：具备物理槽位但因预算不足等待达到 `budgetWaitMs`（默认 1000 ms）的候选，会保护其短缺额度，阻止同级及更低有效优先级任务插队。
- **阻塞定向唤醒**：阻塞通道头部按资源依赖（Pool、Worker、五类预算、槽位、准备窗口、租约、防饥饿保留）登记索引，仅在对应事件发生时重新评估，避免无关池全量重扫。

## 4. Worker Slot、数据所有权与五类资源预算

每个物理 Worker 对应一个 Slot，维护 `id`、`epoch`、状态、当前任务、可选 Session、缓存占用与空闲生命周期。`epoch` 区分不同物理 Worker 实例，防止旧实例的迟到消息污染新任务。Slot 支持懒启动、单物理任务执行、空闲回收与故障隔离。

大数据路径通过 `transferBuffers()`（别名 `transferOwnedBuffers()`）显式转移任务自有 `ArrayBuffer` 所有权，并对完整 backing store 去重。

`BudgetLedger` 管理五类独立预算（其中 `TaskBudget` 申报前三项）：

| 额度 | 用途与持有阶段 | 释放条件 |
| --- | --- | --- |
| `inputBytes` | 输入 Packet 协议字节（含元数据与二进制）；准入至物理结束 | 物理任务结束（异步准备取消需等回调退出） |
| `scratchBytes` | 算法暂存声明；`ctx.scratch` 提供受限 arena（结束自动 detach） | 物理任务结束 |
| `outputBytes` | 在途与待消费结果；Host 编码校验后发送，消费时延迟解码 | 失败/丢弃立即归还；成功结果由 `lease.release()` 归还 |
| `cacheBytes` | Worker 本地长期缓存（三角化、字体、索引、WASM 缓存） | 缩容收到 Host ACK 或物理 Worker 终止完成 |
| `residentBytes` | 独立于任务的常驻业务资源（`resources.acquire` / `acquireSession`） | 租约缩小/释放或所属 Scope/Session 完成清理 |

这些预算约束协议数据包与显式申报额度；普通 JS 堆对象、`JSON.parse`、WASM/GPU 内存与业务保留的外部引用需由应用结合运行环境测量和管理。

## 5. ResultLease 与拉取式分块结果

`ResultLease` 将“任务完成”与“消费者处理完成”解耦，让下游消费速度直接反压上游调度。优先使用 `consumeResult(handle, fn)` 确保异常路径也释放租约；仅需完成通知时设 `discardResult: true`。

大数据流通过拉取式迭代器按块消费：

- `iterateResults()` 每次拉取一个 `TaskHandle` 并持有其 `ResultLease`；下一次拉取、退出迭代或取消时释放租约，结束时等待物理任务完成并执行 `close()`（失败可用 `retryCleanup()` 重试）。
- `iterateSizedResults()` 与 Worker 端 `createSizedResultSource()` 配合处理未知大小的分块：先 `describe` 获取 `token` 与精确 `outputBytes` 上界，再按上界申请输出额度并 `take`。

```mermaid
sequenceDiagram
  participant C as 消费者
  participant I as 分块迭代器
  participant R as Runtime / Session
  participant H as Worker 数据源
  C->>I: next()
  I->>R: 提交 describe 任务
  R->>H: describe()
  H-->>I: token + outputBytes
  I->>R: 按 outputBytes 提交 take 任务
  R->>R: 等待并预留输出额度
  R->>H: take(token)
  H->>H: 生成并校验分块数据
  H-->>R: Packet
  R-->>I: ResultLease
  I-->>C: 当前块
  C->>I: 再次 next() 或退出
  I->>R: 释放当前结果租约
```

`describe` 阶段保留的计划状态需计入所属 Session 的资源预算；详细用法见 [文件、Session 与分块结果](file-and-session.md)。

## 6. 取消模型、亲和性与 Session

### 取消模型

- **`cooperative`（默认）**：向 Worker 发送取消消息，任务通过 `ctx.signal` 与 `ctx.checkpoint()` 响应；适合可分块循环与异步解析。
- **`discard`**：调用方立即结束等待，物理任务继续执行直至完成并丢弃结果；适合短同步任务或需要保留缓存副作用的场景。
- **`terminate`**：终止物理 Worker 并由新 Worker 承接后续任务（需配置 `pool.allowHardCancel: true`）；适合长同步计算。

### 亲和性

任务通过 `affinity`（单字符串或 `{ keys }`）提供软亲和性。调度器优先选择历史命中 key 较多的空闲 Worker，不等待忙碌 Worker，也不跨 Scope、Pool 或优先级生效。

### Session 与 SessionGroup

Session 独占物理 Worker（状态 `unbound → bound → closed / lost`），用于承载 DuckDB、SQLite、GDAL 或长驻 WASM 实例：

- `scope.session(pool)` 为惰性绑定；`scope.acquireSession(pool, options)` 提前完成握手并支持联合预留 `residentBytes`，提供 `immediate`（不足即拒）与 `wait`（排队等待）两种模式。
- 显式标记 `reclaimable: true` 且无活跃/排队任务、无未释放租约与清理的空闲 Session 可按 `reclaimPriority` 与最近使用顺序被回收。Worker 丢失进入 `lost` 后，由应用重建业务状态。
- `scope.sessionGroup(sessions)` 借用同源已绑定 Session，按资源上报的缓存 footprint 与任务 `affinity.keys` 交集数选择空闲成员（同分选最久未使用），不接管成员初始化与销毁。

## 7. Worker 本地缓存与不透明资源

`CacheStore` 按 Scope / Session 命名空间隔离，同时约束字节数与条目数：

- **普通缓存**：`set()` / `setPinned()` 校验 `dataByteLength(value, { resident: true })`，普通条目按 LRU 淘汰；纯数值视图优先使用 `setBinary()` 零复制保存原生视图，避免索引枚举开销。
- **不透明资源**：`setResource(key, value, bytes, disposer, { trim })` 管理数据库与 WASM 句柄，支持动态 `resize()`、上报内部缓存快照 `report()` 与可选 `trim` 回调。`await delete(key)` / `await release()` 等待异步 disposer 完成后才归还额度；硬终止路径的外部资源清理由应用恢复策略负责。

## 8. 交互资源预留与动态维护

`interactiveReserve`（全局）与 `pool.interactiveWorkers`（池级）可为 `interactive` 任务隔离 Worker、执行槽位、准备窗口、结果租约与五类字节额度（默认均为 0）。非交互任务只能使用扣除预留后的容量；优先级老化不改变资源类别；预留不抢占正在执行的任务。

| 接口 | 作用 |
| --- | --- |
| `resizePool()` | 调整池容量与每 Worker 缓存目标，受构造硬上限约束；忙碌 Worker 延迟缩容 |
| `trim()` | 主动缩减缓存与空闲 Worker，可配置是否回收可回收 Session |
| `setMemoryPressure()` | 由应用上报 `normal` / `moderate` / `critical` 压力，触发目标缩减与安全回收 |
| `pool.adaptive` | 显式启用后，按排队、缓存 miss 反馈与空闲时长在配置范围内自动调整目标 |

维护操作通过屏障串行协调：缓存缩容收到 Host ACK 后归还全局额度，物理终止失败保留占用并通过 `retryTermination()` 重试。详见 [资源调度指南](resource-scheduling.md)。

## 9. 通信协议（v7）

Runtime 与 Host 必须使用同一协议版本（当前为 v7）。消息携带 Worker `epoch`，消息类型包括：`hello`、`ready`、`request`、`progress`、`progress-ack`、`result`、`error`、`cancelled`、`cancel`、`release-scope`、`released`、`cache-control`、`cache-controlled`。

- **握手与请求**：握手阶段由 Worker 上报支持的任务列表；`request` 携带 `epoch`、`id`、`scope`、可选 `session`、`task`、`payload`（Packet）、`maxOutputBytes`、`maxOutputBlobBytes`、`maxScratchBytes`。
- **数组编码（v7）**：普通数组的连续元素按位置编码，首个空洞后的元素与自定义属性保留显式键。
- **流控与确认**：`progress` 限制 4 KiB 元数据、单条在途，收到 `progress-ack` 前合并为最新快照；Scope 销毁等待 `released` 确认；缓存维护在物理任务完成后执行，等待 `cache-controlled` ACK。终态与控制 ACK 顺带回传有界资源计数与 footprint 快照。
- **信任边界**：接收侧先执行原生消息反序列化再做协议校验，Runtime 面向可信 Worker；自定义 endpoint 需在发送前遵守相同的协议与额度约束。

## 10. 可观测性与验证入口

排查任务阻塞时，先查看 `runtime.diagnostics().waiting` 区分 Worker 容量、准备窗口、五类预算、结果租约、Session 状态或维护屏障原因，再结合 `handle.timing`（`queueMs`、`startupMs`、`prepareMs`、`roundTripMs`、`workerMs`、`totalMs`）定位瓶颈阶段。

`runtime.stats` 汇总全局计数、预算峰值、缓存统计、资源缓存统计、回收原因与调度索引计数；`onDiagnostic` 接收运行与维护错误，且观察回调自身的异常与任务执行隔离。

| 目录或入口 | 验证内容 |
| --- | --- |
| `test/*.test.mjs` | 调度、预算、协议、取消、Session、维护、结果迭代与故障回归 |
| `test/contracts.ts` | 公共 API 的 TypeScript 类型契约 |
| `test/browser/` | Chrome、Firefox、WebKit 中的真实 Worker 行为 |
| `test/stress/` | 大数据处理、取消风暴与背压压力场景 |
| `scripts/package-smoke.mjs` | 包导出与离线安装包冒烟检查 |
| `benchmarks/` | 调度、缓存、协议、常驻资源与阻塞队列专项基准 |
| `examples/` | 浏览器与 Node 接入示例 |

Loopback 适合可控故障与协议检查，真实并行与吞吐需通过平台 Worker 验证。验收记录见 [测试与验收](testing.md)，基准条件与结果见 [性能测试](performance.md)。
