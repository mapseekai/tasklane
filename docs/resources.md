# 资源与调度契约

本文定义 tasklane 的字节计费、调度公平性、生命周期清理、Worker 缓存、附件、异步准备与业务错误契约。所有限制均为硬约束，超限直接拒绝。

## 额度和数据边界

### 协议计费与对象图编码

`inputBytes` 和 `outputBytes` 按协议包大小预留和校验，计费覆盖标量、普通数组、对象图、二进制缓冲区与附件引用：

- **根值**：字符串按 UTF-16 字节数，数字与 64 位 `BigInt` 按 8 字节，布尔按 1 字节，`null` / `undefined` 为 0；根 `ArrayBuffer` / 视图按完整 backing store 计费。
- **复合对象图**：编码为扁平图元数据、独立 buffer 列表与 `File` / `Blob` 附件表。费用 = 元数据字符串 UTF-16 字节 + 唯一 backing store 字节 + 附件引用费用（每附件 64 字节 + MIME 字符串）。
- **数组编码（协议 v7）**：普通数组的连续自有可枚举元素按位置编码（省去下标字符串）；首个空洞后的元素与自定义属性保留显式键。解码复用 JSON 解析数组并还原空洞、循环引用、别名、`-0`、`NaN`/`Infinity`、`undefined` 与 `BigInt`。
- **大数组建议**：大量坐标使用 `{ op, xy: Float64Array }` 并显式声明 `transfer: [xy.buffer]`（仅传 `TypedArray` 不会自动转移）。`packetByteLength(value)` 会完整编码输入，仅适合已有小型数据；大型数据应先声明安全上界，准入后再同步构造。

发送方在 `postMessage` 前编码并检查额度。Runtime 接收结果时仅检查封装与字节数；首次读取 `lease.value` 时解码并缓存，非法图在消费时抛错并自动释放租约。直接 `release()` 或 `discardResult: true` 不触发解码。

### 编码硬上限

| 维度 | 上限 |
| --- | ---: |
| 对象数 | 100,000 |
| 遍历边数 | 1,000,000 |
| 唯一 backing store 数 | 4,096 |
| `File` / `Blob` 附件数 | 256 |
| 元数据与附件引用费用 | 64 MiB |

数组长度与 `Map` / `Set` 条目数在遍历前检查；普通对象属性逐项计数。支持标量、普通数据属性、数组、`Map` / `Set`、`Date` / `RegExp`、二进制 buffer/view 与 `File` / `Blob`；自定义类实例通过 Session 的 `setResource()` 管理。

### 计费函数与内存边界

- `binaryByteLength(value, limits)`：统计唯一二进制 backing store。
- `packetByteLength(value)`：按任务协议规则计算输入/输出包字节数。
- `dataByteLength(value, limits)`：统计普通驻留数据的 backing store、字符串、数字、属性名，以及每个非二进制对象 16 字节的结构费用；普通缓存用此函数检查低报。
- `scratchBytes`：准入声明。`ctx.scratch.allocate(bytes)` 分配受限的临时 `ArrayBuffer`，超限拒绝；`ctx.scratch.release(buffer)` detach 所有别名，任务结束自动关闭 arena。普通 `new`、`JSON.parse`、WASM/native/GPU 内存与引擎临时分配由应用自行估算，实际 JS 堆和 RSS 需结合运行环境测量。
- **信任边界**：Runtime 面向可信 Worker。`serve()` 在发送前校验协议与额度；自定义 endpoint 需遵守相同边界（接收侧原生反序列化先于 Runtime 校验）。不可信算法应隔离在操作系统级受限进程中。

## 调度

- **并发上限**：默认 `maxActiveTasks = min(pool capacity, maxWorkers)`，覆盖 Worker 启动、同步 `prepare` 与执行。等待队列默认上限 `1024`；生产者应使用有限提交窗口控制业务侧闭包与 Promise 数量。
- **优先级策略**：默认 `priorityPolicy: 'strict'`，可准入的 `interactive` 始终优先于 `foreground` / `background`（低优先级任务可能长期等待）。设为 `'ageing'` 后，每 `ageingMs` 提升一级。两种策略仅在准入时生效，不抢占执行中的任务。
- **组公平性**：按优先级、Scope/group 服务历史选择任务；同优先级、组、Pool/Session 通道内保持 FIFO，不同 Pool/Session 的阻塞头部互不遮挡。空闲组历史最多保留 `4096` 项，新组以当前服务时钟初始化，流式补充沿用历史。
- **预算防饥饿**：具备物理槽位条件但因预算不足等待达到 `budgetWaitMs`（默认 `1000 ms`）的候选任务，会锁定其短缺额度，阻止同级及更低有效优先级任务插队（更高优先级任务不受阻，`'ageing'` 按提升后优先级比较）。判断同时区分全局额度与非交互类别额度：仅非交互额度不足时，不阻挡可使用交互预留的任务。

## 结果与 Scope

- **结果消费**：`settled` 在物理任务结束后兑现；成功结果由 `ResultLease` 持有。优先用 `consumeResult(handle, fn)` 确保正常与异常路径均释放额度。无需结果时设 `discardResult: true`，成功后立即释放输出额度，`result` 返回已释放租约（访问 `.value` 抛 `RESULT_RELEASED`），失败仍通过 `result` 抛出。
- **数量上限**：`maxResultLeases` 默认 `1024`（计入未释放租约与已准入的非丢弃任务，零字节结果同样计数）；`maxScopes` 默认 `4096`（含子 Scope，超限抛 `BUDGET_EXCEEDED`）。临时作用域优先用 `runtime.withScope()`。
- **诊断与清理**：通过 `stats.scopes`、`stats.leases` 和 `resourceDiagnostics()` 定位泄漏。`scope.dispose()` 等待任务、子 Scope、Session 及 Worker 释放 ACK（按 Scope ID 与 Worker epoch 匹配，默认 `releaseTimeoutMs = 10000`）；超时或清理失败会拒绝，可重试。`disposeWithin(ms)` 仅限制等待时间，后台清理继续。
- **同步准备约束**：`prepare()` 必须同步返回；返回 Promise/thenable 立即以 `INVALID_ARGUMENT` 拒绝并归还额度，同步代码返回后会复核执行截止时间。异步输入准备使用 `enqueuePrepared()`。
- **终止隔离**：物理终止失败会保留槽位与额度（见 `stats.quarantinedWorkers`）。故障解除后调用 `runtime.retryTermination()`，确认终止成功后再清理并重试 `dispose()`。

## Worker 本地资源

- **普通缓存**：`cache.set()` / `setPinned()` 的声明字节必须不小于 `dataByteLength(value, { resident: true })`；外部扩容须重新申报。检查 `Map`/`Set`、`Date`/`RegExp` 与 buffer/view 的附加可枚举字段（`TypedArray` 索引元素不消耗 `maxEntries`，但枚举索引本身随长度增开销）。
- **纯二进制缓存**：`cache.setBinary(key, view)` 在同一 backing store 上保存新原生 `TypedArray`/`DataView`，固定 `byteOffset` 与 `byteLength`，不枚举索引、不复制缓冲区，丢弃附加属性和子类行为，按完整 backing store 计费。缓存持有期间禁止 transfer、detach 或扩容该 backing store。
- **不透明资源**：Session 使用 `cache.setResource(key, value, bytes, disposer)` 保存数据库、WASM 等实例，信任声明字节并固定在 Session Worker 内。销毁期间继续占额度，失败保留条目供重试，替换同名资源前必须先 `await cache.delete(key)`。Scope 释放 ACK 与正常关闭等待 disposer 完成；硬取消或异常终止路径的外部资源由应用恢复策略负责。

```ts
ctx.cache.setResource('db', database, estimatedBytes, async (db) => {
  await db.close();
});
await ctx.cache.delete('db');
```

## Progress 与取消

- **Progress 限制**：仅允许普通对象、数组、有限数字、字符串、布尔与 `null`/`undefined`（禁止二进制）；上限为 64 个对象、256 条边、4 KiB 元数据。单任务最多一条在途 progress，发送间隔至少 16 ms，等待 ACK 期间仅保留最新快照。任务结束后关闭发送，后续 `checkpoint()` 拒绝。
- **事件循环让出**：`ctx.checkpoint()` 在 Node 使用 `setImmediate`，浏览器优先 `scheduler.yield`、回退 `MessageChannel`。
- **发送前取消**　`enqueue` 和 `enqueuePrepared` 在读取准备结果、复制转移列表及编码后再次检查取消状态。此时已取消的任务不会发给 Worker，Runtime 也不会转移输入缓冲区。已发送的缓冲区无法通过取消取回。
- **取消与截止时间**：启动期取消仍受 `executionTimeoutMs` 约束；已发送的 Worker 任务超时会强制终止。
- **协议版本**：当前为协议 v7（支持数组按位置编码、progress ACK、Scope release ACK 与 `cache-control` / `cache-controlled`）。主线程包与 Worker bundle 必须同步升级。

## File/Blob 附件

- **限额独立**：每消息最多 256 个不同 `File`/`Blob`（重复引用按对象身份计一次，不同切片分别计费）。`blobLimits.inputBytes` / `outputBytes` 默认 `0`（非负安全整数），限制单包附件逻辑大小总和，与全局 `inputBytes` / `outputBytes` 独立。非空附件必须显式设置 `blobLimits`，超额错误报告实际字节数、限额与字段名。
- **元数据与克隆**：`packetByteLength` 计入每附件 64 字节引用费用、MIME 与文件名/`lastModified` 元数据，不包含文件内容大小。附件通过结构化克隆传递（Node 通过 `Blob` 附件与显式元数据还原 `File`，要求环境具备 `File` 构造器）；额外业务字段放外层普通对象。
- **内存归属**：读取产生的 `ArrayBuffer`、解码暂存与常驻缓存分别申报。`ResultLease.release()` 释放租约引用；调用方另存的 `File`/`Blob` 自行管理。示例见 [文件、Session 与分块结果](file-and-session.md)。

## 异步准备阶段

`prepare` 和 `prepareAsync` 都在调用线程执行：`prepare` 已绑定 Worker 并占 active 槽位；`prepareAsync` 在绑定 Worker 前执行，但其中的同步计算仍阻塞调用线程（异步 I/O 放 `prepareAsync`，CPU 计算放 Worker handler）。

- **原子预留**：`enqueuePrepared()` 在调用 `prepareAsync` 前预留 `inputBytes`、`outputBytes`、`max(preparationScratchBytes, budget.scratchBytes)` 与结果租约名额，直至物理任务结束（输出部分移交 `ResultLease`）。
- **并发窗口**：`maxPreparingTasks`（默认 2）限制生产中与已准备待发送的总数，同时计入 `stats.queued` 与 `maxQueuedTasks`。同优先级、Scope/group、Pool/Session 通道按 FIFO 准入，其他通道可独立准备。
- **超时与取消**：`queueTimeoutMs` 管首次准入前等待；`executionTimeoutMs` 从准备准入开始覆盖全程；`preparationTimeoutMs` 单独约束生产回调（默认等于 `executionTimeoutMs`）。取消或超时立即拒绝 `result`，待回调物理结束后释放准备资源。
- **观测**：`stats.preparing`、`stats.prepared`、`stats.preparationReserved`（已含在 `reserved` 中）与 `resourceDiagnostics()` 展示准备阶段状态；`settled` 在生产或 Worker 物理结束后兑现。

## 迭代器清理重试

`iterateResults()` 的 `close` 失败通过 `closed` 和触发清理的调用传播。`retryCleanup()` 等待已提交任务 `settled` 后重新调用 `close`（并发重试共享同一次尝试）。迭代保持结束状态；重试成功以 `retryCleanup()` 返回值为准，原 `closed` 保留首次结果。

## 业务错误

Worker 抛出的业务异常封装为 `RuntimeError`（`code: 'REMOTE_ERROR'`），业务信息保存在 `error.remoteError`：

- 基本字段从普通数据属性读取：`name` / `code` 最长 128 字符，`message` 最长 1024 字符，`stack` 最长 4096 字符；截断时置 `truncated: true`。
- `details` 支持有限数字、字符串、布尔、`null`、普通对象与数组，上限为 8 层深度、128 次计费访问与 4 KiB 字节；超限或非法类型置 `detailsOmitted: true` 并保留基本错误。
- Host 发送前整理，Runtime 接收时复核。物理故障与取消分别使用 `WORKER_FAILED` 和 `ABORTED`。

## 常驻资源、Session 准入与动态维护

- 常驻资源租约（`resources.acquire`）、`acquireSession()` 联合准入与空闲回收、多 key 亲和性、`SessionGroup` 路由、`interactiveReserve`、阻塞队列索引、`resizePool` / `trim` / `setMemoryPressure` 与自适应控制，详见 [资源调度、常驻额度与内存压力](resource-scheduling.md)。
- 两阶段可变大小分块（`iterateSizedResults` / `createSizedResultSource`）契约与示例，详见 [文件、Session 与分块结果](file-and-session.md#6-两阶段可变大小分块iteratesizedresults)。
