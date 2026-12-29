# API 参考

## 1. 包入口

| 入口 | 能力 |
| --- | --- |
| `@mapseekai/tasklane` | Runtime、Scope、Session、SessionGroup、浏览器 Worker 工厂、二进制工具、分块迭代、公共类型 |
| `@mapseekai/tasklane/host` | Worker Host、任务注册、`HostContext`、Worker 本地缓存、`createSizedResultSource` |
| `@mapseekai/tasklane/node` | Node.js `worker_threads` 适配器（`nodeWorker`、`nodeEndpoint`、`nodeHost`） |
| `@mapseekai/tasklane/testing` | 基于 `structuredClone` 的同线程回环端点（`createLoopback`） |

## 2. createWorkerRuntime

```ts
const runtime = createWorkerRuntime({
  pools: {
    compute: {
      factory: browserWorker('/workers/compute.js'),
      size: 2,
      cacheBytes: 32 * MiB,
    },
  },
});
```

主要配置：

| 配置 | 默认值 | 作用 |
| --- | ---: | --- |
| `maxWorkers` | 所有 Pool `size` 之和 | Runtime 最大物理 Worker 数 |
| `maxPreparingTasks` | 2 | 异步准备中与已准备待发送的总窗口 |
| `maxActiveTasks` | `min(pool capacity, maxWorkers)` | 同时处于 Worker 启动、同步 `prepare` 或执行阶段的任务数 |
| `maxQueuedTasks` | 1024 | 等待执行准入的任务与 Session 请求总数（含异步准备阶段） |
| `budgets.inputBytes` | 64 MiB | 输入数据包总额度 |
| `budgets.scratchBytes` | 128 MiB | 算法暂存总额度 |
| `budgets.outputBytes` | 64 MiB | 执行中与待消费结果总额度 |
| `budgets.cacheBytes` | 128 MiB | Worker 长驻缓存总额度 |
| `budgets.residentBytes` | 128 MiB | 跨任务常驻资源总额度 |
| `startupTimeoutMs` | 10000 | Worker 启动与协议握手超时（ms） |
| `queueTimeoutMs` | 120000 | 等待准入超时（ms） |
| `executionTimeoutMs` | 120000 | 准入后全程超时，覆盖启动、准备与执行（ms） |
| `priorityPolicy` | `'strict'` | 严格优先级；`'ageing'` 允许跨优先级提升 |
| `ageingMs` | 2000 | `'ageing'` 策略提升间隔（ms） |
| `budgetWaitMs` | 1000 | 等待预算任务触发短缺保护的时间（ms） |
| `releaseTimeoutMs` | 10000 | Scope 释放确认超时（ms） |
| `maxResultLeases` | 1024 | 未释放租约与已准入非丢弃任务总数上限 |
| `maxResourceLeases` | 4096 | 常驻资源租约总数上限 |
| `maxScopes` | 4096 | 根与子 Scope 总数上限 |
| `maxAffinityEntries` | 4096 | 亲和性历史记录上限 |
| `interactiveReserve` | 全 0 | 为 `interactive` 预留的 Worker、槽位、租约与五类字节额度 |
| `onDiagnostic` | — | 运行与维护异常回调 |

## 3. PoolOptions 与 Worker 工厂

```ts
interface PoolOptions {
  factory: () => WorkerEndpoint;
  size: number;
  cacheBytes?: number;
  cacheEntries?: number;
  allowHardCancel?: boolean;
  idleTimeoutMs?: number;
  interactiveWorkers?: number;
  adaptive?: AdaptivePoolOptions;
}
```

- `cacheBytes` 默认 `0`，`cacheEntries` 默认 `4096`，`allowHardCancel` 默认 `false`，`idleTimeoutMs` 默认 `30000`（`0` 禁用空闲过期），`interactiveWorkers` 默认 `0`。
- 默认每个存活 Worker 预留完整 `cacheBytes`；启用 `resizePool` / `setMemoryPressure` / `adaptive` 后按已确认的当前目标计账，构造值保持硬上限。
- 省略 `adaptive` 时不自动扩缩容；详细配置见 [资源调度指南](resource-scheduling.md#7-可选自适应控制)。

### browserWorker

```ts
factory: browserWorker(new URL('./worker.js', import.meta.url), { name: 'compute-worker' })
```

默认创建 module Worker；Classic Worker 需传 `{ type: 'classic' }`。

### nodeWorker

```ts
import { nodeWorker, nodeEndpoint, nodeHost } from '@mapseekai/tasklane/node';
```

`nodeWorker()` 创建 `worker_threads` Worker，`nodeHost()` 在 Worker 入口传给 `serve()`，`nodeEndpoint(worker)` 包装已有专用 Worker 实例。Runtime 拥有 endpoint 的终止权，不得将同一物理 Worker 交给多个 Runtime 共享。

## 4. Scope

```ts
const scope = runtime.createScope('map-a');
const child = scope.createScope('roads');
await scope.dispose();
```

每个 Scope 拥有独立的任务、结果租约、常驻资源租约、Session 与 Worker 缓存命名空间，适合映射地图实例、数据集、数据源或文档生命周期。

`scope.dispose()` 等待任务、子 Scope、Session 与 Worker 释放确认（超时或清理失败会拒绝，可重试）。`scope.disposeWithin(ms)` 与 `runtime.disposeWithin(ms)` 仅限制等待时间，超时后后台清理继续。

临时作用域优先使用 `withScope()`：

```ts
const value = await runtime.withScope('temporary', async (scope) => {
  return consumeResult(scope.enqueue('project', options), (result) => summarize(result));
});
```

回调结束后自动销毁作用域；返回后仍保留的数据引用由调用方自行管理。

## 5. 任务提交

### 动态任务名与输入类型

使用任务目录时，Scope、Session 和 SessionGroup 的 `enqueue`、`enqueuePrepared` 都会检查任务名与输入是否匹配。传入联合类型的任务名时，输入必须适用于每个候选任务。单个任务仍可接受自己的联合输入类型。

如果泛型转发器把任务名和选项分开传递，`Tasks[K]['input']` 在 `K` 为联合类型时可能过宽。可以先收窄任务名，或将每个任务名和对应选项组成元组再转发。

```ts
import type { RuntimeScope, TaskOptions } from '@mapseekai/tasklane';

type Tasks = {
  ping: { input: string; output: number };
  convert: { input: Float64Array; output: Float32Array };
};
type Submission = {
  [K in keyof Tasks]: [name: K, options: TaskOptions<Tasks[K]['input']>];
}[keyof Tasks];

function submit(scope: RuntimeScope<Tasks>, ...args: Submission) {
  return scope.enqueue(...args);
}
```

对于上面的任务目录，也可以用 `Parameters<RuntimeScope<Tasks>['enqueue']>` 定义 `Submission`。将提取的元组展开传回原方法时，任务名仍须与选项匹配。异步准备可从 `enqueuePrepared` 提取参数，或使用 `PreparedTaskOptions`。

分块读取的 `iterateSizedResults` 也要求 `prepare` 的输入适用于 `task` 指定的所有候选任务。

带字符串索引的目录仍会检查显式声明的任务名。如果名称已扩大为 `string`，编译器只能按索引签名检查。JavaScript 调用方也需自行保证输入正确。

### scope.enqueue

```ts
const handle = scope.enqueue('project', {
  pool: 'compute',
  priority: 'interactive',
  group: 'roads',
  affinity: 'source-a/shard-17',
  cancellation: 'cooperative',
  signal,
  queueTimeoutMs: 5000,
  executionTimeoutMs: 30000,
  budget: {
    inputBytes: 8 * MiB + 4096,
    scratchBytes: 16 * MiB,
    outputBytes: 8 * MiB + 4096,
  },
  prepare: ({ signal }) => {
    signal.throwIfAborted();
    const packet = createPacket();
    return { payload: packet, transfer: transferBuffers(packet.coordinates) };
  },
});
```

- **`priority`**：`'interactive' | 'foreground' | 'background'`，默认 `'foreground'`。
- **`group`**：同一 Scope 内的公平调度分组键（如 `layer-roads`、`raster-tiles`）。
- **`affinity`**：软 Worker 亲和性，支持字符串或 `{ keys: readonly string[] }`（最多 128 个 key，单 key 最长 1024 字符）。
- **`budget`**：准入时预留的 `{ inputBytes, scratchBytes, outputBytes }`，须覆盖二进制数据与协议元数据。
- **`prepare`**：获得准入后在调用线程**同步**执行，必须直接返回 `{ payload, transfer? }`；返回 Promise/thenable 会以 `INVALID_ARGUMENT` 拒绝。
- **`onProgress`** 收到进度时执行。回调抛错或返回的 Promise 被拒绝时，Runtime 增加 `observerErrors` 并通知 `onDiagnostic`。进度确认和任务完成都不等待观察回调。诊断回调自身的失败不会再次触发诊断。
- **`discardResult`**：设为 `true` 时，任务成功后立即丢弃结果并归还输出额度，`result` 返回已释放租约（访问 `.value` 抛 `RESULT_RELEASED`），失败仍通过 `result` 抛出。

### blobLimits

```ts
scope.enqueue('open', {
  pool: 'reader',
  budget: { inputBytes: 4096, scratchBytes: 0, outputBytes: 0 },
  blobLimits: { inputBytes: file.size, outputBytes: 0 },
  prepare: () => ({ payload: file }),
});
```

可选 `{ inputBytes: number; outputBytes: number }`，省略时均为 `0`；提供对象时两项必填。限制每包 `File`/`Blob` 逻辑大小总和，重复引用按对象身份计一次，与全局 `inputBytes`/`outputBytes` 独立。`packetByteLength(file)` 仅计引用与元数据费用。详见 [资源与调度契约](resources.md#fileblob-附件)。

### scope.enqueuePrepared / session.enqueuePrepared

```ts
const task = scope.enqueuePrepared('convert', {
  pool: 'compute',
  budget: { inputBytes: 8 * MiB, scratchBytes: 16 * MiB, outputBytes: 8 * MiB },
  preparationScratchBytes: 4 * MiB,
  preparationTimeoutMs: 30_000,
  executionTimeoutMs: 120_000,
  prepareAsync: async ({ signal }) => {
    const bytes = await loadInput(signal);
    signal.throwIfAborted();
    return { payload: bytes, transfer: transferBuffers(bytes) };
  },
});
await consumeResult(task, consumeOutput);
```

- `prepareAsync` 在调用线程执行，适合 `fetch`、`Blob.arrayBuffer()` 等异步 I/O；CPU 密集计算应放入 Worker handler。
- `maxPreparingTasks`（默认 `2`）限制准备中与已准备待发送的任务总数。任务额度在 `prepareAsync` 执行前原子预留，scratch 按 `max(preparationScratchBytes, budget.scratchBytes)` 计费；Worker 在执行准入时绑定。
- Session 使用 `SessionPreparedTaskOptions`，由绑定关系提供 pool 与亲和性。详见 [资源与调度契约](resources.md#异步准备阶段)。

## 6. TaskHandle 与 ResultLease

```ts
interface TaskHandle<T> {
  readonly id: string;
  readonly state: TaskState;
  readonly timing: TaskTiming;
  readonly result: Promise<ResultLease<T>>;
  readonly settled: Promise<void>;
  cancel(reason?: unknown): void;
}
```

- **`state`**：`'queued' | 'preparing' | 'prepared' | 'starting' | 'running' | 'cancelling' | 'succeeded' | 'failed' | 'cancelled'`。
- **`result`**：兑现 `ResultLease<T>` 或拒绝错误。
- 本地准备失败时，`result` 保留抛出的普通 `Error` 实例。若抛出的值无法转换成文本，运行时用带原始 `cause` 的 `Error` 拒绝任务。Worker 端无法读取的错误元数据会被省略，普通业务失败仍返回 `REMOTE_ERROR`。
- **`cancel(reason?)`** 请求取消。取消生效时，`result` 以 `ABORTED` 拒绝，原始原因保留在错误的 `cause` 中。无法读取原因文本时使用默认消息。
- **`settled`**：在物理生命周期结束后兑现，不表达业务成功或失败。
- **`timing`**：`queueMs`、`startupMs`、`prepareMs`、`roundTripMs`、`workerMs`、`totalMs`。

```ts
const lease = await handle.result;
try {
  await consume(lease.value);
} finally {
  lease.release();
}
```

`ResultLease` 包含 `value`（首次读取时解码）、`byteLength`（传输计费量）、`released` 与 `release()`。输出额度在 `release()` 后归还 Runtime。优先使用 `consumeResult(handle, fn)` 自动释放租约。

## 7. 分块结果迭代

### iterateResults

```ts
import { iterateResults, consumeResult } from '@mapseekai/tasklane';

const chunks = iterateResults({
  signal,
  next: (signal) =>
    session.enqueue('next', {
      budget: chunkBudget,
      prepare: () => ({ payload: { cursorId } }),
      signal,
    }),
  isDone: (value) => value.done,
  close: () => consumeResult(session.enqueue('closeCursor', closeOptions), () => {}),
});
for await (const chunk of chunks) {
  await consumeChunk(chunk);
}
await chunks.closed;
```

- 每次拉取一个块，下一次 `next()`、`return()`、`dispose()` 或 `AbortSignal` 均会释放当前 `ResultLease`；`isDone` 命中时在内部释放结束标记。并发 `next()` 以 `INVALID_ARGUMENT` 拒绝。
- `for await` 的 `break` 和异常通过 `return()` 触发清理；手工调用 `next()` 需在 `finally` 中调用 `dispose()`。
- `closed` 保存首次清理尝试的结果；清理失败后可显式调用 `retryCleanup()` 重试（重试期间并发调用共享同一次尝试，以 `retryCleanup()` 返回值确认恢复）。

### iterateSizedResults 与 createSizedResultSource

输出块大小无法预先估算时，使用两阶段协议：主入口导出 `iterateSizedResults`（`SizedResultOptions`、`ChunkDescriptor`），host 入口导出 `createSizedResultSource`。先 `describe` 获取 `token` 与精确 `outputBytes` 上界，再按该上界申请输出预算并执行 `take`。完整示例与约束见 [文件、Session 与分块结果](file-and-session.md#6-两阶段可变大小分块iteratesizedresults)。

## 8. Session 与 SessionGroup

```ts
// 惰性 Session：首个任务绑定 Worker
const lazy = scope.session('database');

// 显式准入 Session：返回时已完成握手并独占 Worker，可联合申请 residentBytes
const primary = await scope.acquireSession('database', {
  mode: 'wait',
  timeoutMs: 5000,
  signal,
  residentBytes: 64 * MiB,
});
const replica = await scope.acquireSession('database', {
  mode: 'immediate',
  reclaimable: true,
  reclaimPriority: 10,
});

// SessionGroup：按 reader 缓存 footprint 在空闲成员间路由
const group = scope.sessionGroup([primary, replica]);
await primary.dispose();
```

- Session 状态：`'unbound' | 'bound' | 'lost' | 'closed'`；被回收时 `session.reclaimed` 为 `true`。
- 任务 B 正在异步准备或已准备好等待发送。若取消 B 时又硬取消了同一 Session 中运行的任务 A，B 的 `result` 仍以 `ABORTED` 拒绝并保留原始 `cause`，`settled` 后状态为 `cancelled`。即使在取消回调中同步申请新 Session，B 的终态也不会改变。其他未取消的排队任务收到 `SESSION_LOST`。
- 若 Session 先丢失，仍在执行 `prepareAsync` 的任务会收到 `SESSION_LOST`。`signal.reason` 与 `result` 的拒绝原因是同一个错误对象。在 `abort` 监听器中或 `result` 拒绝后调用 `cancel()` 都不会改变该错误。准备回调退出后才归还额度，`settled` 后状态为 `failed`。
- 传入 `residentBytes` 时通过 `session.resident` 管理对应 `ResourceLease`；省略时不创建。
- `mode: 'immediate'` 容量不足时抛出 `SessionAdmissionError`（`code: 'CAPACITY_UNAVAILABLE'`，含 `pool` 与 `reasons`）。
- 完整准入、回收顺序与 `SessionGroup` 路由规则见 [资源调度指南](resource-scheduling.md)。

## 9. 常驻资源、扩缩容与内存压力

```ts
// 常驻资源租约（runtime / scope / session 均提供 resources.acquire）
const alloc = scope.resources.acquire({ kind: 'resident', bytes: initialBytes });
alloc.resize(nextBytes);
alloc.release();

// 动态维护（均返回 Promise<MaintenanceReport>，并发维护需串行 await）
await runtime.resizePool('compute', { size: 2, cacheBytes: 8 * MiB });
await runtime.trim({ pool: 'compute', cacheBytesPerWorker: 0, workersPerPool: 1, reclaimSessions: true });
await runtime.setMemoryPressure('moderate'); // 'normal' | 'moderate' | 'critical'
```

- `interactiveReserve` 与 `pool.interactiveWorkers` 为交互任务预留物理与字节资源，默认均为 `0`；资源与 Session 准入优先级默认 `'foreground'`。
- 详细默认值、回收条件与自适应控制见 [资源调度指南](resource-scheduling.md)。

## 10. Worker Host 与 HostContext

```ts
import { browserHost, output, serve } from '@mapseekai/tasklane/host';

serve(browserHost(self), {
  project(input, ctx) {
    const result = projectCoordinates(input);
    return output(result, [result.buffer]);
  },
});
```

`HostContext` 成员：

- `ctx.signal`、`ctx.scopeId`、`ctx.sessionId`、`ctx.epoch`、`ctx.outputLimit`（当前任务已准入输出字节上界）。
- **`ctx.progress(value)`**：普通对象/数组与有限标量，上限 4 KiB 元数据、64 对象、256 边，禁止二进制；发送间隔至少 16 ms，单条在途，ACK 前合并为最新快照；任务完成后不发送。
- **`ctx.scratch`**：`allocate(bytes)`（不超过任务 `scratchBytes`）、`release(buffer)`（detach 全部 view）、`bytes`、`limit`。任务结束自动关闭 arena；普通 JS/WASM 堆由应用管理。
- **`ctx.checkpoint()`**：让出真实事件循环以接收取消消息；任务完成后调用以 `CLOSED` 拒绝。长同步循环可选 `cancellation: 'terminate'` 并启用 `pool.allowHardCancel: true`。

### Worker 本地缓存（`ctx.cache`）

```ts
ctx.cache.get(key);
ctx.cache.set(key, value, bytes);
ctx.cache.setBinary(key, typedArrayOrDataView);
ctx.cache.setPinned(key, value, bytes);
const res = ctx.cache.setResource(key, value, bytes, disposer, { trim });
res.resize(nextBytes);
res.report({ hits, misses, evictions, usedBytes, keys });
await res.release(); // 或 await ctx.cache.delete(key)
```

- `set()` / `setPinned()` 采用有界 LRU / 固定策略，`bytes` 须不小于 `dataByteLength(value, { resident: true })`。
- `setBinary()` 保存共享 backing store 的新原生视图（保留类型、`byteOffset`、`byteLength`，丢弃附加属性），不枚举索引、不复制缓冲区，按完整 backing store 计费。
- `setResource()` 管理数据库、WASM 等不透明资源，返回 `CacheResourceLease`（支持 `resize`、`report`、`release` 及可选 `trim` 回调）。

## 11. Transferable 与数据计费工具

```ts
return {
  payload: bytes,
  transfer: transferBuffers(bytes), // 同义别名：transferOwnedBuffers(bytes)
};
```

`transferBuffers()` 接受 `ArrayBuffer` 与覆盖完整 backing store 的 TypedArray，自动去重。

返回准备结果前请构造好 `payload` 和完整的 `transfer` 列表。运行时在读取 `payload` 前复制一次列表。不要依赖 `payload` 的 getter 补填或替换待转移的缓冲区。

```ts
binaryByteLength(value, limits); // 唯一二进制 backing store 字节数
packetByteLength(value);         // 协议包计费字节数（含元数据；会完整编码，仅适合已有小型输入）
dataByteLength(value, limits);   // 普通驻留数据计费（缓存校验传 { resident: true }）
```

默认遍历上限：`maxObjects: 100_000`、`maxEntries: 1_000_000`、`maxPending: 100_000`、`maxMetadataBytes: 64 MiB`。详见 [资源与调度契约](resources.md#计费函数与内存边界)。

## 12. 统计、诊断与恢复

- `runtime.stats`：`queued`、`active`、`preparing`、`prepared`、`workers`、`closingWorkers`、`quarantinedWorkers`、`scopes`、`leases`、`resourceLeases`、`sessionsReclaimed`、`workerStarts`、`workerTerminations`、`inputBytes`、`outputBytes`、`cacheUsedBytes`、`reserved`、`peakReserved`、`preparationReserved`、`completed`、`cancelled`、`failed`、`observerErrors`、`cacheStats`、`resourceCacheStats`、`reclaim`、`scheduler`。
- `runtime.diagnostics()`：返回 `RuntimeDiagnostics` 只读快照，含全局上限、`memoryPressure`、每池目标/实际占用、缓存统计、上报资源与等待任务/Session 的阻塞原因。
- `runtime.resourceDiagnostics()`：定位持有任务、租约、常驻资源与 Session 的 Scope 所有者。
- `await runtime.retryTermination()`：重试物理终止失败的隔离 Worker。
- `await runtime.disposeWithin(ms)`：限制关闭等待时间，超时后后台清理继续。

## 13. 错误码与远端业务错误

| 错误码 | 含义 |
| --- | --- |
| `INVALID_ARGUMENT` | 配置或任务参数校验失败 |
| `CLOSED` | Runtime / Scope / Session 已关闭 |
| `QUEUE_FULL` | 等待队列达到上限 |
| `QUEUE_TIMEOUT` | 等待准入达到截止时间 |
| `STARTUP_TIMEOUT` | Worker 启动或握手超时 |
| `EXECUTION_TIMEOUT` | 执行阶段达到截止时间 |
| `BUDGET_EXCEEDED` | 资源额度或数量达到上限 |
| `CAPACITY_UNAVAILABLE` | `acquireSession({ mode: 'immediate' })` 容量不足（`SessionAdmissionError`） |
| `ABORTED` | 任务或准入取消 |
| `WORKER_FAILED` | Worker 端点故障 |
| `PROTOCOL_ERROR` | 协议校验失败 |
| `UNKNOWN_TASK` | Worker Host 缺少任务实现 |
| `SESSION_LOST` | Session 对应 Worker 失效 |
| `HARD_CANCEL_DENIED` | Pool 未启用 `allowHardCancel` |
| `RESULT_RELEASED` | `ResultLease` 已释放 |
| `REMOTE_ERROR` | Worker 任务抛出业务错误 |

`REMOTE_ERROR` 在 `error.remoteError`（`Readonly<RemoteErrorInfo>`）中携带 `name`、`code`、`message` 以及可选 `stack`、`details`（递归 `ErrorDetail`）、`truncated`、`detailsOmitted`。字段长度与序列化上限见 [资源与调度契约](resources.md#业务错误)。
