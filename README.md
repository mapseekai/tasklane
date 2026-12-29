# tasklane

<img src="docs/assets/logo.svg" alt="tasklane logo" width="64" height="64">

[项目主页](https://mapseekai.github.io/tasklane-web/) | [在线文档](https://mapseekai.github.io/tasklane-web/docs/) | [变更日志](https://mapseekai.github.io/tasklane-web/blog/)

面向浏览器 Web Worker 和 Node.js `worker_threads` 的零依赖 TypeScript 任务运行时，用于 CPU 密集型计算与大规模二进制数据处理（GIS、图形、格式转换、文件解析、WASM）。

tasklane 统一管理 Worker 生命周期、任务调度、五类资源预算、数据所有权、取消、亲和性、Session、结果背压与运行指标。

## 核心能力

- **统一 Runtime 与 Scope**：应用级 Runtime、嵌套 Scope 与确定性资源释放。
- **有界 Worker Pool**：限制物理 Worker 数、活跃任务数、准备窗口与等待队列长度。
- **优先级与公平调度**：支持 `interactive / foreground / background` 严格优先级、可选等待老化、组间公平调度与交互资源预留。
- **延迟与异步输入准备**：同步 `prepare()` 在绑定 Worker 后构造输入；`enqueuePrepared()` 在取得额度后异步准备输入。
- **Transferable 与附件**：显式转移 `ArrayBuffer` 所有权；支持受 `blobLimits` 约束的 File/Blob 附件与按范围读取。
- **结果背压与分块迭代**：`ResultLease` 持有输出额度直至消费者释放；`iterateResults()` / `iterateSizedResults()` 提供拉取式分块消费与可重试清理。
- **三种取消模式**：`cooperative`（协作取消）、`discard`（丢弃结果）、`terminate`（终止 Worker）。
- **亲和性、Session 与 SessionGroup**：软亲和性复用缓存；Session 独占 Worker 承载 WASM/数据库句柄；SessionGroup 按 reader 缓存 footprint 路由。
- **Worker 本地缓存与常驻预算**：按 Scope/Session 隔离的有界 LRU、二进制视图缓存、`setResource()` 不透明资源及跨任务 `residentBytes` 租约。
- **动态维护与故障隔离**：协议 v7 握手、Worker epoch、超时/崩溃恢复、`resizePool()`、`trim()`、`setMemoryPressure()` 与可选自适应扩缩容。
- **浏览器与 Node.js**：同一任务模型运行于 Web Worker 和 `worker_threads`，无运行时依赖。

## 文档索引

- [API 参考](docs/api.md)
- [资源与调度契约](docs/resources.md)
- [资源调度、常驻额度与内存压力](docs/resource-scheduling.md)
- [文件、Session 与分块结果](docs/file-and-session.md)
- [架构设计](docs/architecture.md)
- [测试与验收](docs/testing.md)
- [性能测试](docs/performance.md)

## 适用场景

- **大规模二进制转换**：几十 MiB 到 GiB 级的分块处理，如 Float64/Float32 坐标布局转换、投影、几何平坦化、Arrow/Parquet/FlatGeobuf 预处理。
- **GIS 与图形计算**：三角化、Buffer/Clip/Intersect、空间索引构建、栅格解码与重投影、矢量瓦片解析、字体 shaping。
- **WASM 与状态型计算**：通过 Session 绑定同一 Worker，承载 DuckDB、SQLite、GDAL 或带内部缓存的解析器。
- **高交互应用**：用 `interactive`（当前视口）、`foreground`（用户分析）与 `background`（预取/建缓存）区分响应级别。

## 安装与验证

当前版本 `0.3.0`（Worker 协议 v7，升级时主线程包与 Worker bundle 需同步更新）。源码构建和 Node 示例需要 Node.js 22+ 与 pnpm。

从 0.2 升级时，如果 TypeScript 报告动态任务名与输入不匹配，请先收窄任务名，或将任务名与选项[配对转发](docs/api.md#动态任务名与输入类型)。准备输入时请在返回前构造完整的转移列表。

```sh
npm install @mapseekai/tasklane
```

源码构建与验证：

```sh
git clone git@github.com:mapseekai/tasklane.git
cd tasklane
pnpm install --frozen-lockfile
pnpm build
pnpm typecheck
pnpm test
pnpm exec playwright install chrome firefox webkit
pnpm test:browser
pnpm test:stress
pnpm verify
```

性能基准与浏览器示例：

```sh
pnpm benchmark
node benchmarks/node.mjs --quick
pnpm benchmark:browser
pnpm benchmark:scheduler
pnpm benchmark:cache
pnpm dev # 打开 http://127.0.0.1:4196
```

## 快速开始

### 浏览器调用线程

```ts
import {
  browserWorker,
  createWorkerRuntime,
  consumeResult,
  transferBuffers,
} from '@mapseekai/tasklane';
import type { TaskType } from '@mapseekai/tasklane';

type Tasks = {
  convert: TaskType<Float64Array, Float32Array>;
};

const MiB = 1024 ** 2;

const runtime = createWorkerRuntime<Tasks>({
  pools: {
    compute: {
      factory: browserWorker(new URL('./compute.worker.js', import.meta.url)),
      size: 2,
      cacheBytes: 8 * MiB,
    },
  },
  maxWorkers: 2,
  maxActiveTasks: 2,
  budgets: {
    inputBytes: 32 * MiB,
    scratchBytes: 32 * MiB,
    outputBytes: 32 * MiB,
    cacheBytes: 16 * MiB,
  },
});

try {
  await runtime.withScope('dataset', async (scope) => {
    const handle = scope.enqueue('convert', {
      pool: 'compute',
      priority: 'interactive',
      group: 'layer-roads',
      affinity: 'dataset-a/shard-1',
      // 根 TypedArray 按完整 backing store 计费。
      budget: { inputBytes: 8 * MiB, scratchBytes: 0, outputBytes: 4 * MiB },
      prepare: ({ signal }) => {
        signal.throwIfAborted();
        const input = new Float64Array(MiB);
        return { payload: input, transfer: transferBuffers(input) };
      },
    });
    await consumeResult(handle, (value) => {
      console.log('转换后的元素数', value.length);
    });
  });
} finally {
  await runtime.dispose();
}
```

### Worker 端

```ts
import { browserHost, output, serve } from '@mapseekai/tasklane/host';
import type { TaskType } from '@mapseekai/tasklane';

type Tasks = {
  convert: TaskType<Float64Array, Float32Array>;
};

serve<Tasks>(browserHost(self), {
  convert(input) {
    const result = Float32Array.from(input);
    return output(result, [result.buffer]);
  },
});
```

### Node.js

Node.js 使用 `@mapseekai/tasklane/node` 导出的 `nodeWorker()` 和 `nodeHost()`。TypeScript 项目需要与 Node.js 主版本匹配的 `@types/node` 来解析 `node:worker_threads` 类型。例如，Node.js 22 项目可运行 `npm install -D @types/node@22`。

在源码仓库中运行 Node.js 示例

```sh
pnpm build
node examples/node.mjs
```

## 资源模型与执行边界

Runtime 管理五类声明预算：`inputBytes`（输入包）、`scratchBytes`（算法暂存）、`outputBytes`（在途与待消费结果）、`cacheBytes`（Worker 本地缓存）和 `residentBytes`（跨任务常驻资源）。配合 `maxWorkers`、`maxActiveTasks`、`maxPreparingTasks`、`maxQueuedTasks` 和 `maxResultLeases` 约束并发与队列。

使用边界：

- **传输计费**：预算覆盖字符串、普通数组与协议元数据，可用 `packetByteLength(value)` 计算（会完整编码输入，勿在每次发送前重复调用）。大量坐标应使用 `{ op, xy: Float64Array }` 并显式声明 `transfer: [xy.buffer]`。结果在首次读取 `lease.value` 时解码。
- **输入准备**：`prepare` 和 `prepareAsync` 都在调用线程执行。`prepare` 占用 active 槽位与 Worker；`enqueuePrepared` 在绑定 Worker 前准备输入，受 `maxPreparingTasks`（默认 2）约束。异步 I/O 放 `prepareAsync`，CPU 计算放 Worker handler。
- **内存与信任边界**：`ctx.scratch` 提供受额度限制的临时 ArrayBuffer；普通 JS 堆对象、`JSON.parse` 与 WASM 堆由应用自行约束。非空 File/Blob 需显式配置 `blobLimits`（默认输入输出均为 0）。Runtime 面向可信 Worker。
- **结果消费与清理**：优先使用 `consumeResult(handle, fn)` 自动释放租约；无需结果时设 `discardResult: true`；临时作用域使用 `runtime.withScope()`。

完整语义见 [资源与调度契约](docs/resources.md)。

## 推荐起点

交互式浏览器应用可先采用以下参数，再结合基准测试调整：

| 参数 | 建议值 |
| --- | --- |
| Worker 数 | 2 |
| 单任务分块 | 4–16 MiB |
| `interactive` | 当前视口与实时交互 |
| `foreground` | 用户主动触发的分析/导入导出 |
| `background` | 预取与后台缓存构建 |
| Transferable | 任务自有 `ArrayBuffer` |
| Session | 数据库、GDAL、长驻 WASM 实例 |

## License

MIT
