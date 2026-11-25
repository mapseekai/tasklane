# 测试与验收

## 1. 验收结果

2026-09-26 本机验收（`0.2.0-beta.2`，协议 v7；`0.2.0` 正式版无运行时改动）：

| 范围 | 通过 | 失败 | 跳过 |
| --- | ---: | ---: | ---: |
| Node 22.23.1：单元、故障注入、真实 Worker 集成 | 236 | 0 | 0 |
| Node 24.19.0：单元、故障注入、真实 Worker 集成 | 236 | 0 | 0 |
| Chrome / Firefox / WebKit 浏览器 | 81 | 0 | 0 |
| Node 22.23.1：大数据与取消压力 | 4 | 0 | 0 |
| Node 24.19.0：大数据与取消压力 | 4 | 0 | 0 |

同步通过的检查：TypeScript 类型检查、公共 API 类型契约、Biome format/lint、构建、`npm pack --dry-run`、独立目录离线安装 tarball 及 tarball 内真实 Node Worker 冒烟。

另通过 1000 组固定种子的循环对象图探针，对比原生 `structuredClone` 的值与引用身份，并校验稀疏数组与精确预算边界。结构化摘要见 `docs/results/verification.json`，数组编解码基准见 [性能验证与基准](performance.md#数组编解码基准)。

## 2. 核心资源测试

`test/resources.test.mjs` 覆盖：

- `BudgetLedger` 原子预留与幂等释放
- `ArrayBuffer` backing store 去重、`TypedArray` 切片计账、`SharedArrayBuffer` 计账
- 循环对象图、`Map` / `Set`、Transferable 所有权校验
- LRU 缓存、条目上限、Scope 缓存隔离、Session pinned 状态与 `ResultLease` 生命周期

## 3. Runtime 集成测试

`test/runtime.test.mjs` 使用真实 `worker_threads`，覆盖：

- Worker 惰性启动、复用、崩溃与重启
- Transferable 与 structured clone、输入准入、scratch 额度、结果背压
- Scope / 子 Scope 生命周期、三种取消模式、物理任务收敛、队列与执行超时
- 软 affinity、Worker cache、Session 与 `SESSION_LOST`
- 严格优先级、公平调度、多 Pool 资源再分配与高并发请求关联

## 4. 协议、故障注入与回归测试

`test/faults.test.mjs` 使用 `structuredClone` 同域回环端点覆盖：Worker epoch、跨 Scope 隔离、非法协议消息、结果字节校验、异步 `terminate` 与失败隔离、启动超时、Worker factory / `prepare` 异常、Session `ResultLease` 释放、调度元数据回收与配置快照。

`test/regressions.test.mjs` 与 `test/packet.test.mjs` 覆盖：

- 8000 项调度选择、流式组公平性、有界历史、预算防饥饿与交互预留/老化通道隔离
- 跨 Pool 回收、启动期取消、同步握手失败、延迟缩容、回收失败后惰性 Session 准入与提前触发的计时器
- Packet 对象图身份、元数据计费、延迟解码、消费失败释放、20 万数字数组与超宽输入提前拒绝
- 数组按位置编码的预算缩减、空洞、自定义属性、循环别名、特殊数值与嵌套 buffer 转移
- `Blob`/`File` 超额错误字段、普通缓存附加属性、不透明资源异步 disposer 与重试
- Scope 释放 ACK、租约/Scope 上限、`terminate` 重试、Promise `prepare` 拒绝与 Node 错误监听竞态

## 5. 大规模数值正确性

`test/conversion.test.mjs` 使用确定性坐标逐项校验：

- **100 万点 layout**：`Float64 XY → Float32 high/low XY`，重组高低位后与参考值逐点比对。
- **100 万点 Web Mercator**：`lon/lat → Web Mercator → Float32 high/low XY`，与独立公式逐点比对。
- **边界与几何**：空输入、非有限坐标、长度与纬度范围校验、GeoJSON 解析、`Polygon` hole、`MultiPolygon`、offset 索引与末尾字节校验。

## 6. 浏览器与持续负载测试

Playwright 在 **Chrome、Firefox、WebKit** 上各运行 27 项测试（共 81 项），通过真实 Worker URL 与同源 HTTP 服务覆盖：

- 元数据低报、20 万数字数组、scratch 超限、Promise `prepare` 拒绝
- progress 限额/ACK、完成后 context 关闭、`discardResult`、异步资源清理
- 8 MiB Transferable、structured clone、`ResultLease` 背压、Scope 隔离、Session 与错误关联
- `cooperative` / `discard` / `terminate` 取消、100 万点转换、module Worker 配置与大数据示例完成/取消
- 数组按位置编码的循环引用/空洞/特殊数值/所有权转移
- 维护完成唤醒、延迟缩容、交互预留、缓存预算恢复，以及 reader trim 开始后关闭 Session/Scope/Runtime 的清理屏障（每浏览器 12 次）

**持续突发测试（soak）**：`test/browser/maintenance.spec.mjs` 默认每浏览器运行至少 12 秒、24 轮突发负载（含取消、缓存反馈、`moderate`/`critical`/`normal` 切换、空闲收缩与最终资源归零）。可通过环境变量延长至最多 1 小时：

```sh
TASKLANE_SOAK_MS=60000 pnpm exec playwright test test/browser/maintenance.spec.mjs
```

`0.2.0-beta.1` 基线的 1 分钟三浏览器持续测试记录（结束时 Worker、任务、租约与预留字节均归零）：

| 浏览器 | 持续负载轮数 | 成功结果 | 取消 | 压力循环 |
| --- | ---: | ---: | ---: | ---: |
| Chrome | 455 | 5278 | 182 | 152 |
| Firefox | 430 | 4988 | 172 | 144 |
| WebKit | 482 | 5590 | 194 | 161 |

## 7. 大数据压力测试

`pnpm test:stress` 包含 4 项压力测试：

| 场景 | 规模 | 关键断言 |
| --- | --- | --- |
| 1 GiB 逻辑坐标流 | 67,108,864 点，16 MiB/块 × 64 块，2 Worker，慢消费者 | 全量输出指纹一致；峰值 `input <= 32 MiB + 8192 B`，`output <= 32 MiB + 16384 B`；资源归零 |
| 单个 256 MiB ArrayBuffer | 16,777,216 点 `Float64`，单 Transferable 包 | 逐点数值校验通过，Worker 正常释放 |
| 约 55.5 MiB GeoJSON | 100,000 条 LineString，1,600,000 顶点 | feature 顺序、path offsets、平坦化 XY 与数量一致 |
| 1000 请求取消风暴 | 1000 并发请求，666 取消，334 完成 | 剩余结果一一对应，结束时 `queued = active = leases = 0` |

## 8. 性能测试矩阵

完整基准在 Node 与 Chrome 上各运行 `4 组负载 × 7 种执行方式 × 3 次重复`（各 84 次，共 168 次），执行方式覆盖同步主线程、协作式主线程、Runtime clone（1 Worker）、Runtime transfer（1/2/4 Worker）与裸 Worker transfer（2 Worker）。详见 [性能验证与基准](performance.md)。

## 9. 复现命令

```sh
# 完整功能验证与压力测试
pnpm install --frozen-lockfile
pnpm exec playwright install chrome firefox webkit
pnpm verify
pnpm test:stress
pnpm test:package

# 性能基准与快照汇总
pnpm benchmark
pnpm benchmark:browser
pnpm benchmark:scheduler
pnpm benchmark:blocked
pnpm benchmark:cache
pnpm benchmark:packet
node scripts/report.mjs

# 快速抽检与示例
pnpm build
node benchmarks/node.mjs --quick
node benchmarks/browser.mjs --quick
node examples/node.mjs
pnpm dev
```

`scripts/report.mjs` 将原始快照复制到 `docs/results/` 并打印摘要；更新快照后需手动同步 `docs/testing.md`、`docs/performance.md` 和 `docs/results/verification.json`。
