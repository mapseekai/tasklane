# 资源调度、常驻额度与内存压力

本文说明 tasklane 的常驻资源租约、Session 提前准入与回收、多 key 亲和性、SessionGroup 路由、交互资源预留、阻塞队列定向唤醒、动态扩缩容、内存压力与自适应控制。所有能力均基于 Worker 协议 **v7**（主线程包与 Worker bundle 需同步更新）。默认不启用交互资源预留和自适应扩缩容。

## 1. 常驻资源租约

```ts
const runtime = createWorkerRuntime({
  pools,
  budgets: { residentBytes: 256 * 1024 ** 2 },
  maxResourceLeases: 4096,
});
const source = runtime.createScope('raster-source');
const allocation = source.resources.acquire({ kind: 'resident', bytes: initialBytes });
allocation.resize(nextBytes); // 精确且原子；超额抛 BUDGET_EXCEEDED，旧额度不变
allocation.release();         // 幂等
```

- **所有权与生命周期**：`runtime.resources` 由 Runtime 持有；`scope.resources` 由 Scope 持有；`session.resources` 随 Session 成功关闭或回收归还。关闭失败或仍有未完成物理任务时保留额度。Session 进入 `lost` 后仍需调用 `dispose()` 或销毁 Scope 释放租约。
- **预算与上限**：`budgets.residentBytes` 默认 `128 MiB`，`maxResourceLeases` 默认 `4096`。所有 Scope、Session 与 Runtime 租约共享该上限，零字节租约也计入数量。
- **应用职责**：租约仅做额度记账，不会自动释放 `TypedArray`、GPU 对象或外部引用。扩容前先 `resize()`，缩容或释放前先销毁业务数据。数据生命周期长于 Scope 时，应挂载到更高层级的 owner。
- **独立边界**：`cacheBytes`、`residentBytes` 与任务预算彼此独立，不能直接相加当作进程 RSS。

任务结果转为长期业务缓存时，在释放 `ResultLease` 前接管常驻额度：

```ts
const result = await handle.result;
let allocation;
try {
  allocation = source.resources.acquire({ kind: 'resident', bytes: declaredResidentBytes });
  // cache.put 接管数据与 allocation，并在驱逐时调用 allocation.release()。
  cache.put(key, result.value, allocation);
} catch (error) {
  allocation?.release();
  throw error;
} finally {
  result.release();
}
```

Worker 内部不透明资源通过 `ctx.cache.setResource()` 动态申报：

```ts
const resource = ctx.cache.setResource('reader', reader, initialBytes, (r) => r.close());
resource.resize(nextBytes); // 可驱逐普通 LRU 条目，不驱逐其他 pinned 资源
await resource.release();   // 与 await ctx.cache.delete('reader') 语义一致，失败可重试
```

`resize()` 不改变 `pool.cacheBytes` 硬上限和全局 Worker 缓存预留。销毁期间禁止 `resize()`；清理失败不归还额度；旧句柄不能修改或删除后续同名的资源。

## 2. Session 提前准入与空闲回收

```ts
const primary = await source.acquireSession('geotiff', {
  mode: 'wait',
  timeoutMs: 5000,
  signal,
  residentBytes: 64 * 1024 ** 2,
});
primary.resident!.resize(96 * 1024 ** 2);

const replica = await source.acquireSession('geotiff', {
  mode: 'immediate',
  reclaimable: true,
  reclaimPriority: 10,
  residentBytes: 32 * 1024 ** 2,
});
```

- **立即绑定**：`acquireSession()` 返回时已完成握手并独占 Worker，不依赖首个任务。`scope.session(pool)` 仍保持惰性绑定。
- **联合预留**：传入 `residentBytes` 时与 Worker 联合准入，通过 `session.resident` 管理；传 `0` 仍占用一个租约，省略则不创建。等待期间不持有部分资源；启动中取消或失败在物理清理完成后归还额度。
- **准入模式**：
  - `immediate`：仅使用当前可用或可创建的槽位，不触发回收、不等待释放（仍等待新 Worker 握手）；不足时抛 `SessionAdmissionError`（错误码 `CAPACITY_UNAVAILABLE`，含 `pool` 与 `reasons`）。
  - `wait`：默认沿用 `queueTimeoutMs`，支持 `timeoutMs` 与 `signal` 取消；与普通任务共享 `maxQueuedTasks` 上限。
- **回收规则**：
  - 仅必需 Session 的准入会回收可回收 Session；普通任务不驱逐显式 Session。同池必需请求优先于等待中的可回收副本，副本间互不驱逐。
  - 回收顺序：先回收其他池的普通空闲 Worker，再按 `reclaimPriority` 从小到大、最后按最近使用时间选择空闲可回收 Session；目标池已满时只回收该池。
  - `residentBytes` 或租约数量不足时，即使仍有空闲 Worker，也可跨池回收持有常驻资源的空闲副本。`immediate` 和可回收副本请求不主动触发回收。
  - 保护条件：存在执行中/排队中/准备中任务、未释放 `ResultLease`、进行中清理或正在获取的 Session 不可回收。
- **清理与失效**：回收等待异步 disposer 和物理终止确认。清理失败保留占用并触发 `onDiagnostic`，应用可通过原 `session.dispose()` / `scope.dispose()` 重试；物理终止失败通过 `runtime.retryTermination()` 重试，且隔离 Worker 不阻止回收其他健康空闲 Worker。被回收的 Session 状态为 `closed`、`reclaimed` 为 `true`，不会自动重建业务状态。

## 3. 多 key 亲和性与 SessionGroup

### 普通池的多 key 亲和性

```ts
scope.enqueue('decode', {
  ...options,
  affinity: { keys: ['source-1/block-A', 'source-1/block-B'] },
});
```

提交时复制并去重 `keys`（单任务最多 128 个，单 key 最长 1024 字符）。任务成功后记录该 Scope/Pool 的历史位置；选择空闲 Worker 时按命中历史 key 数量排序，同分按最近使用顺序。不等待忙碌 Worker，也不跨 Scope、Pool 或优先级生效。历史总数受 `maxAffinityEntries` 约束，Worker 终止和 Scope 清理会删除对应记录。

### SessionGroup 与真实 footprint 路由

```ts
const primary = await scope.acquireSession('raster');
const replica = await scope.acquireSession('raster', { reclaimable: true });
// 应用先分别执行 open，确保成员对应同一业务数据源。
const readers = scope.sessionGroup([primary, replica]);
const handle = readers.enqueue('decode', {
  budget: { inputBytes: 4096, scratchBytes: 1024 ** 2, outputBytes: 1024 ** 2 },
  affinity: { keys: ['source/level/block-1', 'source/level/block-2'] },
  prepare: () => ({ payload: request }),
});
```

`sessionGroup()` 最多借用 128 个已绑定且同属一个 Runtime、Scope、Pool 和准入优先级的 Session。组支持 `enqueue()` / `enqueuePrepared()`，不拥有成员生命周期，也不自动初始化或复制 reader。普通 Session 任务仍绑定其原 Worker。

路由只考虑空闲且未处于清理或缩容中的成员：按上报 footprint 与请求 `affinity.keys` 的交集数排序，同分选最久未使用的 Worker。最佳成员忙碌时立即选其他可用成员；全部失效时返回 `SESSION_LOST`。排队中的组任务会保护候选副本不被当作空闲副本回收。

Worker 通过不透明资源租约上报 reader 内部缓存：

```ts
const resource = ctx.cache.setResource('reader', reader, reservedBytes, (r) => r.close(), {
  trim: async (targetBytes) => {
    await reader.trimCache(targetBytes);
    resource.report(reader.cacheReport());
    return reader.reservedBytes; // 清理后仍需保留的额度
  },
});
resource.report({
  hits: 120,
  misses: 8,
  evictions: 3,
  usedBytes: 512 * 1024,
  keys: ['source/level/block-1', 'source/level/block-2'],
});
```

`report()` 为完整替换快照：`hits` / `misses` / `evictions` 必须是从资源创建起累计的单调不减安全整数；`usedBytes` 不得超过已申请额度。单资源最多上报 128 个 key（单 key 最长 1024 字符），单 Worker 最多 64 个资源、共 1024 个 key。快照随任务终态、Scope 释放 ACK 和缓存控制 ACK 回传，而非实时轮询。`trim` 后未上报新快照会清空旧 key。

## 4. 交互任务资源预留

```ts
const runtime = createWorkerRuntime({
  pools: {
    raster: { factory, size: 4, cacheBytes: 16 * 1024 ** 2, interactiveWorkers: 1 },
  },
  maxWorkers: 4,
  maxActiveTasks: 4,
  maxPreparingTasks: 2,
  maxResultLeases: 16,
  interactiveReserve: {
    workers: 1,
    activeTasks: 1,
    preparingTasks: 1,
    resultLeases: 2,
    budgets: { outputBytes: 16 * 1024 ** 2, residentBytes: 32 * 1024 ** 2 },
  },
});
const session = await scope.acquireSession('raster', { priority: 'interactive' });
```

所有预留默认 `0`。`foreground` / `background` 合计只能使用总上限减去预留后的容量；`interactive` 可使用总上限。`interactiveReserve.budgets` 支持全部五类字节预算；池级 `interactiveWorkers` 与全局 `workers` 分别生效。预留执行槽位不会自动预留 Worker，需要物理隔离时需同时配置 Worker 与缓存额度。

Session 准入和 `resources.acquire()` 默认优先级为 `foreground`，Session 内任务默认继承该优先级。启用 Worker/cache 隔离时，受保护的 `interactive` Session 不接受降级为非交互的任务。优先级老化只改变排队顺序，不改变资源类别；老化后仍分交互/非交互通道，避免非交互队头阻塞交互任务。

预留不抢占执行中的任务、不驱逐必需 Session，也不提供延迟 SLA。未释放的 `ResultLease` 继续占用所属类别额度。

## 5. 阻塞队列定向唤醒

调度器为阻塞的通道头部登记依赖（Pool、Worker、五类预算、执行槽位、准备窗口、结果租约与防饥饿保留），仅在对应事件发生时重新评估。同通道队尾新增任务不会触发阻塞头部的重复检查；取消头部、准备完成和优先级老化会自动更新索引。

`stats.scheduler` 暴露 `blockedBuckets`、`eligibilityChecks` 和 `wakeups`。全局维护或回收屏障结束时会唤醒各池（含终止失败后等待健康副本的满池队列）。Session 准入队列仍按必需性与优先级检查。

运行 `pnpm benchmark:blocked` 可在真实 Node Worker 上验证索引行为（100 / 1000 / 4000 个阻塞通道下，独立池执行 100 个任务仅增加 100 次候选检查）。

## 6. 手动扩缩容与内存压力

```ts
const resized = await runtime.resizePool('raster', { size: 2, cacheBytes: 8 * 1024 ** 2 });
const pressured = await runtime.setMemoryPressure('moderate');
await runtime.setMemoryPressure('critical');
await runtime.setMemoryPressure('normal');
const trimmed = await runtime.trim({
  pool: 'raster',
  cacheBytesPerWorker: 0,
  workersPerPool: 1,
  reclaimSessions: true,
});
```

- **硬上限与延迟缩容**：构造时的 `pool.size` 和 `cacheBytes` 是硬上限；`size` 下限为 `max(1, interactiveWorkers)`。降低 `size` 不终止忙碌 Worker 或必需 Session，超额空闲 Worker 在任务结束后、下次准入前回收；恢复容量会取消待回收计划。
- **压力级别**：
  - `moderate`：容量与每 Worker 缓存目标约减半。
  - `critical`：容量降至池预留允许的最小值，缓存目标降至 `0`，尝试回收全部空闲普通 Worker 与可回收 Session。
  - `normal`：恢复进入压力前的目标，不预热 Worker，不重建已关闭 reader。压力期间的临时 `resizePool` / `trim` 不覆盖恢复目标。
- **`trim()` 参数**：默认作用于全部池，`cacheBytesPerWorker` 和 `workersPerPool` 默认 `0`，`reclaimSessions` 默认 `true`（传 `false` 保留所有 Session）。
- **回收顺序与保护**：普通缩容同时检查总数与非交互上限，非交互超额时先回收非交互 Worker。满足类别约束后先回收普通空闲 Worker，再按 `reclaimPriority` / 最近使用顺序回收可回收 Session。每次实际回收前重新确认候选空闲。
- **缓存缩容**：先驱逐普通 LRU，再调用 `setResource` 注册的 `trim` 回调。回调需先释放数据再返回剩余额度，勿在回调内再次 `resize()`。未注册回调的 pinned 资源保留；若存活 pinned 超过目标，该 Worker 缩容失败并保留原预留。
- **确认与报告**：缓存缩容收到 Host ACK 后归还全局额度；扩容先预留差额。维护调用返回 `MaintenanceReport`（回收 Worker 数、归还缓存字节与逐 Worker `failures`）。部分失败不回滚已完成清理；并发维护调用会被拒绝，需串行 `await`。

压力级别由应用提供。tasklane 不探测浏览器可用内存，也不管理未申报的主线程或 GPU 内存。

## 7. 可选自适应控制

```ts
const pool = {
  factory,
  size: 8,
  cacheBytes: 32 * 1024 ** 2,
  adaptive: {
    minWorkers: 2,
    minCacheBytes: 4 * 1024 ** 2,
    sampleMs: 1000,
    idleMs: 30000,
    missRatio: 0.2,
  },
};
```

仅在配置 `adaptive` 时启用。初始目标为下限且不预热。默认值：`minWorkers = max(1, interactiveWorkers)`，`minCacheBytes = cacheBytes / 4`，`sampleMs = 1000`，`idleMs = 30000`，`missRatio = 0.2`。

> 配置 `size: 8, adaptive: {}` 时初始目标为 `1`，持续排队时每个采样周期最多增加 `1`。需要突发即用满容量时，省略 `adaptive` 或调高 `minWorkers`。

- **扩容**：队列持续有等待时，每 `sampleMs` 递增 1 个 Worker 目标；发生 cache miss 且存在驱逐或已满、miss 比例达到 `missRatio` 时，缓存目标增加约 50%（不超过硬上限）。反馈依赖 `CacheStore` 与 reader 自报计数。
- **缩容**：空闲达到 `idleMs` 后退回下限，遵守相同的安全回收条件。
- **异步协调**：各池独立采样。忙碌或启动中的 Worker 延后执行缓存调整，待空闲后补齐；扩容预算不足时暂存差额，预算恢复后自动重试。非 `normal` 压力或手动维护期间暂停自动调整，失败通过 `onDiagnostic` 上报。

## 8. 遥测与诊断

- `runtime.diagnostics()`：返回只读快照，包含全局上限、当前 `memoryPressure`、每池目标与实际占用（`capacity` / `maxCapacity` / `workers`、`cacheBytesPerWorker` / `maxCacheBytesPerWorker` / `cacheReservedBytes`），以及等待任务和 Session 的阻塞原因（含 `interactive-reserve`、`maintenance`）。
- `stats.cacheStats` / 每池 `cacheStats`：普通 `CacheStore` 的累计 `hits` / `misses` / `evictions`（仅计自动 LRU/trim 驱逐，不计替换、`delete` 或 owner 关闭）。Worker 更换后累计值保留。
- `stats.resourceCacheStats` / 每池 `resourceCacheStats`：reader 自报的内部缓存累计值，与 `CacheStore` 统计分开。
- 每池 `resources`：各上报资源的 ID、Scope/Session、名称、`reservedBytes`、`usedBytes`、`keys` 与计数快照，随资源销毁移除。
- `stats.reclaim` / 每池 `reclaim`：资源准入与维护回收的 `attempts` / `succeeded` / `failed`，`byReason` 区分 `capacity`、`resident`、`pressure`、`resize`、`adaptive`（普通 `dispose`、空闲过期和显式 `retryTermination` 不重复计入）。
