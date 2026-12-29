# 文件、Session 与分块结果

本文说明在 tasklane 中按范围读取 `File` / `Blob`、缓存大型数值数据、规划常驻 Session 容量，以及使用拉取式与两阶段可变大小分块结果。

## 1. 按范围读取 File/Blob

任务用 `blobLimits` 声明文件内容的逻辑大小上限，用 `budget.inputBytes` 预留消息元数据空间。协议通过附件表传递 `File` / `Blob`，在 Worker 内按范围读取。计费规则见 [资源与调度契约](resources.md#fileblob-附件)。

分块示例包含 [Worker 处理器](https://github.com/mapseekai/tasklane/blob/v0.2.0/examples/file-chunks/handlers.mjs)、[浏览器入口](https://github.com/mapseekai/tasklane/blob/v0.2.0/examples/file-chunks/worker.mjs) 和 [拉取客户端](https://github.com/mapseekai/tasklane/blob/v0.2.0/examples/file-chunks/read.mjs)。请在源码仓库根目录执行 `pnpm dev`，然后在示例页控制台运行以下代码。

```js
const { createWorkerRuntime, browserWorker } = await import('/dist/index.js');
const { readFileChunks } = await import('/examples/file-chunks/read.mjs');
const runtime = createWorkerRuntime({
  pools: {
    files: {
      size: 1,
      cacheBytes: 128,
      factory: browserWorker('/examples/file-chunks/worker.mjs'),
    },
  },
});
try {
  const file = new File([new Uint8Array(200_000)], 'example.bin');
  for await (const chunk of readFileChunks(runtime, file)) {
    console.log(chunk.byteLength); // 每次最多 64 KiB
  }
} finally {
  await runtime.dispose();
}
```

示例为每个文件创建一个 Session，用 `ctx.cache.setResource()` 保存文件引用和游标，并通过 `iterateResults()` 逐块拉取：

- 每次仅发出一个 `next` 任务，消费完当前块后才释放 `ResultLease` 并请求下一块。
- `break`、消费者抛错或 `AbortSignal` 取消都会关闭 Scope。
- 底层使用 `Blob.slice().arrayBuffer()`；取消时等待已开始的原生读取返回，再检查信号并决定是否推进游标。
- 示例为游标和文件引用申报 128 字节缓存；读取产生的 64 KiB buffer 归入任务 `outputBytes`。真实解码器的中间数组、WASM 内存和外部缓存需另行申报；主线程保留已消费块时，由调用方接管其内存管理。

实现自定义分块协议时的约束：

- 使用 header、序号、总数和完整性校验保证数据完整。
- 同时限制单块字节数与对象数，拆分或拒绝超大单条记录。
- 分别计账 Worker 源数据、中间状态、在途块与主线程累计结果。
- 消费者退出时通过 `return()` 关闭迭代器；手工调用 `next()` 时在 `finally` 中调用 `dispose()`。
- Session 进入 `lost` 后，由业务新建 Session 并重新打开文件；有副作用的任务按业务策略决定是否重试。

`ctx.progress()` 仅用于可合并的状态快照，数据块必须通过带 `ResultLease` 的任务结果传输。

## 2. 大型数值缓存

普通 `ctx.cache.set()` 检查 `TypedArray` 自定义属性时会枚举索引，大视图容易触发遍历上限。纯数值数据有两种低开销方式：

1. **优先使用 `ctx.cache.setBinary(key, view)`**：保留类型、`byteOffset` 和 `byteLength`，不枚举索引、不复制缓冲区，按完整 backing store 计费（丢弃附加属性和子类行为）。
2. **保存完整 `ArrayBuffer` 并在读取时重建视图**：

```js
const values = new Float32Array(1_000_001);
ctx.cache.set('values', values.buffer, values.buffer.byteLength);
const buffer = ctx.cache.get('values');
if (buffer) {
  const cachedValues = new Float32Array(buffer);
  // cachedValues 与缓存共享 backing buffer，所有权留在 Worker 内。
}
```

注意事项：

- 切片视图仍按完整 backing store 计费；需还原偏移或元素类型时，另存元数据并计入预算。
- 普通 LRU 条目可能被淘汰，业务需处理未命中。
- 同一 backing store 应保存在一个条目中供多视图复用；各条目独立计费。
- WASM、数据库和 reader 实例使用 Session 的 `setResource()`，按业务上界申报并提供 disposer。

## 3. 常驻 Session 与共享 Runtime

惰性 Session 创建时为 `unbound`，首次绑定 Worker 后独占槽位直至关闭或失效；需要提前确定容量时使用 `scope.acquireSession()`（见 [资源调度指南](resource-scheduling.md#2-session-提前准入与空闲回收)）。

容量规划示例：应用上限为 8 个 Worker 时，可将常驻 Pool `size` 设为 5，为短任务保留 3 个槽位。任务准入同时受 `maxActiveTasks`、全局 `cacheBytes` 和 `residentBytes` 约束。

打开常驻资源前先取得准入名额，关闭并完成物理释放后再归还。达到上限时选择等待或回收可重建副本，保持既有必需 Session 的归属。Runtime 由应用统一持有，各业务模块仅销毁自己的 Scope；第三方自行创建的线程需纳入整体容量规划。

## 4. 异步打包与大对象图

- 同步构造用 `prepare()`；异步 I/O 打包用 `enqueuePrepared()`，在 `prepareAsync()` 执行前取得准备窗口与任务额度。
- 用 `preparationScratchBytes` 声明准备临时内存，用 `budget.inputBytes` 声明跨阶段保留的输入；CPU 密集的打包放入 Worker handler。
- 大数据优先使用二进制编码，显式声明输入/输出预算与 `transfer`。
- Classic Worker 需显式传 `{ type: 'classic' }` 并将 host 打包进 Worker 产物。

## 5. 拉取式分块结果（`iterateResults`）

从 `@mapseekai/tasklane` 导入 `iterateResults()`，传入 `next`、`isDone` 和 `close`（完整示例见 [API 参考](api.md#7-分块结果迭代)）：

- `next(signal)` 返回 `TaskHandle`，每次在归还上一块 `ResultLease` 后才发起新请求。
- `isDone(value)` 判断结束标记，结束标记在内部直接释放。
- `close()` 定义清理范围：自建 Scope/Session 时在 `close` 中 `dispose()`；借用 Session 时仅关闭游标，保留调用方对 Session 的所有权。
- `return()`、`dispose()` 和 `AbortSignal` 都会释放当前租约并触发清理；`for await` 在 `break` 或异常时自动调用 `return()`，手工拉取需在 `finally` 中调用 `dispose()`。
- `closed` 保存首次清理结果；清理失败可调用 `retryCleanup()` 重试。业务失败与清理失败同时发生时抛出 `AggregateError`。

## 6. 两阶段可变大小分块（`iterateSizedResults`）

当每块输出大小无法预先估算时，使用两阶段协议：`describe` 先返回下一块的精确字节上界，`take` 按该上界申请输出预算后再编码发送。

主入口导出 `iterateSizedResults()`，host 入口导出 `createSizedResultSource()`。Source 最多保存一份待消费的 chunk plan：

```ts
// Worker 端：将 source.close 注册为 cache.setResource 的 disposer
const source = createSizedResultSource({
  maxChunkBytes,
  plan: (ctx) => reader.planNext(ctx.signal),
});
// handler: describe => source.describe(ctx); take => source.take(token, ctx)

// 调用线程：describeOptions 需覆盖小型 descriptor 的协议元数据
const chunks = iterateSizedResults({
  session,
  task: 'take',
  maxChunkBytes,
  budget: { inputBytes: 1024, scratchBytes },
  describe: (signal) => session.enqueue('describe', { ...describeOptions, signal }),
  prepare: (chunk) => ({ payload: chunk.token }),
  close: () => session.dispose(),
});
for await (const chunk of chunks) {
  await consumeChunk(chunk);
}
await chunks.closed;
```

关键约束：

- `outputBytes` 必须覆盖包含协议元数据的完整数据包上界。
- 错误 `token`、超过 `maxChunkBytes`、实际编码超出声明或已准入 `outputBytes` 不足时均拒绝。
- `take` 在调用 `plan.dispose()` 前编码一次元数据快照，Host 直接复用该快照并复核上界，不重复遍历对象图。`plan.dispose()` 仅释放临时状态，不得破坏交给消费者的输出缓冲区。
- `plan` 的驻留内存应计入所属 Session 的资源预算。
- 取消时等待物理任务结束后再执行 `close()`；`close()` 支持重试，`break` 不预取下一块。
- `File` / `Blob` 附件不属于此 helper 的契约，需传文件时直接使用普通任务的 `blobLimits`。
