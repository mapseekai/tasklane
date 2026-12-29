# 性能验证与基准

所有基准脚本均按当前协议规则预留元数据额度：输入输出包含元数据计费，结果在首次读取 `lease.value` 时解码，调度默认严格优先级。

仓库 `docs/results/node.json`、`docs/results/browser.json` 和 `docs/results/stress.json` 为 2026-09-24 协议更新前的历史快照，保留用于复现和对照。评估当前 `0.3.0` 实现需重新运行完整矩阵；当前功能验收见 [测试与验收](testing.md)。

## 数组编解码基准

```sh
pnpm benchmark:packet
```

对 10 万个递增数字、5 万组 `[i, i]` 坐标、10 万个元素的 `Float64Array` 及含该 `TypedArray` 的对象测量编码、解码和协议计费量。预热 3 次、正式测量 11 次取中位数，不含输入构造、跨线程传输与 handler 执行。如需对比旧实现，构建后运行 `node benchmarks/packet.mjs /path/to/baseline/packet.js`。

2026-09-26，Apple M4、Node 22.23.1，同进程对比协议 v7 按位置数组编码前后的测量结果：

| 输入 | 编码（前 → 后） | 解码（前 → 后） | 协议计费（前 → 后） |
| --- | ---: | ---: | ---: |
| 10 万个数字 | 19.0 → 11.4 ms | 45.6 → 1.7 ms | 3.16 → 1.18 MB |
| 5 万组坐标 | 44.5 → 28.8 ms | 44.4 → 12.5 ms | 8.31 → 6.13 MB |

普通数组省去了连续元素的字符串下标，解码复用 JSON 解析得到的数组，但仍需遍历与 JSON 编解码，且受对象数和遍历边上限约束。协议 MB 按十进制计算（元数据按字符串长度 × 2 计费），不代表实际 JS 堆占用。

大规模坐标应放入 `TypedArray` 字段：上述两个 `TypedArray` 用例编解码均低于 0.01 ms，协议计费为 800,000 字节及 286 字节对象元数据（不含 buffer 克隆或转移开销；转移需显式提供 `transfer`）。

## 调度、阻塞索引与缓存基准

```sh
pnpm benchmark:scheduler
pnpm benchmark:blocked
pnpm benchmark:cache
```

### 调度器批次基准

1 个预热 Node Worker、8 个 `interactive` 组、一次性入队，每档运行 3 次：

| 任务数 | 批次总耗时中位数 | 三次运行最大定时器延迟 |
| ---: | ---: | ---: |
| 500 | 19.3 ms | 1.9 ms |
| 1000 | 24.0 ms | 1.4 ms |
| 2000 | 47.6 ms | 2.2 ms |
| 8000 | 148.5 ms | 12.3 ms |

批次墙钟时间覆盖整个批次的执行过程；功能回归另检查 8000 项任务的选择次数，不依赖易受负载影响的时间阈值。

### 阻塞队列索引基准

`pnpm benchmark:blocked` 使用真实 Node Worker，分别测量首次选择和阻塞后的调度。

- 首次选择在同一轮提交 100、1000、4000 个通道，前面的 Session 等待已占满的池，最后一项使用空闲池。分别测量同组和跨组，从提交最后一项到消费结果，包含首次扫描。每组预热一次，报告随后七次的中位数 `firstResultMedianMs`。
- 阻塞后检查独立池连续执行 100 个任务时的候选检查次数。此时已有 100、1000、4000 个通道挂起，预期各增加 100 次检查。

### 缓存 key 构造基准

100 万次操作、预热后取 3 次中位数：JSON tuple 方式为 69.0 ms，命名空间数字前缀为 7.9 ms。该测试仅覆盖 key 构造，不包含缓存查找、数据检查与驱逐。

## 大数据基准矩阵

```sh
pnpm benchmark
pnpm benchmark:browser
```

Node 与 Chrome 分别运行 4 组负载 × 7 种执行方式 × 3 次重复（各 84 次，合计 168 次）。Node 每个用例启动独立进程，Chrome 每个用例使用新 context；正式计时前完成 3 个完整块预热。

负载：

- 64 MiB `Float64` XY → `Float32` high/low 布局
- 64 MiB、256 MiB 经纬度 → Web Mercator → high/low 布局
- 100,000 条 LineString（1,600,000 顶点，约 55.5 MiB UTF-8 GeoJSON）→ 平坦几何数组

执行方式：同步主线程、协作式主线程、Runtime clone（1 Worker）、Runtime transfer（1/2/4 Worker）、裸 Worker transfer（2 Worker）。

正式耗时包含输入生成、传输、调度和全量输出 checksum 消费，排除启动、预热与磁盘 I/O。所有模式的输出指纹必须一致。读取 `lease.value` 的解码耗时计入消费阶段；`timing.totalMs` 仅记录任务完成前的耗时。

指标定义：

| 指标 | 含义 |
| --- | --- |
| 基准 `inputBytes` / `outputBytes` | 业务二进制数组字节数，用于计算吞吐量 |
| `runtimeStats.inputBytes` / `outputBytes` | 协议计费量（含元数据） |
| `runtimeStats.peakReserved` | 准入声明额度的峰值 |
| `prepareMs` | 同步 `prepare` 回调耗时 |
| `roundTripMs` | dispatch 到终态消息往返时间（不含主线程解码） |
| `workerMs` | Host 开始执行到发送结果前耗时（含输入解码与输出编码） |
| `maxTimerLagMs` | 8 ms 心跳的最大延迟 |
| Node RSS | 含 Worker 的进程采样峰值（可能漏掉采样间隔瞬时峰值） |

浏览器基准不测 RSS。GeoJSON 的 `JSON.parse` 与算法直接创建的对象不由 scratch arena 自动度量，其 `scratchBytes` 仍需算法声明。

快速抽检（小矩阵、单次计时，不替代完整统计）：

```sh
pnpm build
node benchmarks/node.mjs --quick
node benchmarks/browser.mjs --quick
```

## 大数据正确性与背压

```sh
pnpm test:stress
```

4 项测试覆盖 1 GiB 累计分块流、单个 256 MiB buffer、约 55.5 MiB GeoJSON 及 1000 请求取消风暴。1 GiB 流使用 2 个 Worker、每块 16 MiB 和慢消费者，断言 input 峰值不超过 `32 MiB + 8192 bytes`，output 不超过 `32 MiB + 16384 bytes`。这些测试验证数据正确性、声明额度和生命周期收敛，不代表相同数据量的 JS 堆或进程 RSS 受同一上限控制。

## 参数选择

浏览器示例使用 4 MiB 分块和 1/2/4 Worker。应用应在真实负载下对比吞吐量、定时器延迟、`queueMs`、资源预留与进程内存来确定 Worker 数。任务自有 `ArrayBuffer` 使用 Transferable；业务仍持有的数据需保留原值或在 `prepare` 中复制当前分块。生产者应使用有限提交窗口，避免排队闭包捕获大量业务对象。

## 原始结果与更新流程

历史快照位于 [docs/results](https://github.com/mapseekai/tasklane/tree/main/docs/results)。重新生成完整快照：

```sh
pnpm benchmark
pnpm benchmark:browser
pnpm test:stress
node scripts/report.mjs
```

`scripts/report.mjs` 将 `benchmark-results/` 下的 `node.json`、`browser.json`、`stress.json` 复制到 `docs/results/` 并打印摘要。更新快照后需手动同步本文与 `docs/results/verification.json`，核对运行日期、代码版本与重复次数。
