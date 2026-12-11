# Day 1 压测与混沌实验报告：AIGC-Gateway-Runtime 四组核心验证

> 2026-12-11 后续代码审计补充：本报告保留最初历史数据。GPU 计费/执行数字是模拟 sleep handler 调用计数，没有调用真实 GPU 或供应商账单；原 HTTP SSE 实现先缓冲后发送，Day 1 测试只验证 SSE 格式。本轮增量改为逐帧 flush，并新增首帧时序回归。不能把历史术语扩大为生产验证结论。

- **运行时间（UTC+8）**：`2026-12-11T11:00:31+08:00`
- **代码 Commit SHA**：`5ba971f73c3d9dbd526a23103cedd15dec377149`（运行前工作区干净：`True`）
- **Python 环境**：`3.12.10` / `Windows-11-10.0.26300-SP0`
- **Pytest 退出码**：`0`（详见 `reports/runs/day1_chaos_bench/pytest_stdout.txt`）

## 实验 1：异步 DAG 并行调度 vs 串行基线（6 节点多模态创作链路）

拓扑：`copywrite(llm) -> [shot1_t2v || shot2_t2v || shot3_t2v || voiceover_tts] -> timeline_render`

| 执行模式 | 端到端 Wall Time (ms) | 加速比 |
| --- | ---: | ---: |
| Serial Baseline | 438.44 | 1.00x |
| **Async Parallel DAG** | **188.01** | **2.33x** |

## 实验 2：混沌故障注入（主节点 65% 失败 + 160ms 抖动）— 熔断器对比

| 方案 | 成功率 | 平均延迟 (ms) | P95 延迟 (ms) | P99 延迟 (ms) | 主节点调用 / 失败 | 熔断触发次数 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 无熔断器 (仅 Failover) | 100.0% | 63.68 | 221.13 | 221.99 | 7 / 6 | 0 |
| **开启三态熔断器** | **100.0%** | **50.17** | **219.98** | **220.5** | **4 / 4** | **1** |

## 实验 3：高并发幂等风暴测试（50 并发重复提交 + 1 次篡改载荷攻击）

- 并发重复提交数：`50`
- 实际触发下游 GPU 计费执行次数：**`1`**（0 次重复计费）
- 唯一 Job ID 数：`1`（首请求 `submitted=1`，并发合并 `in_progress=49`）
- 任务完成后再次提交返回：`replayed`（Job ID 一致：`True`）
- 复用同一 Key 但篡改请求体拦截（HTTP 409 Conflict）：**`True`**

## 实验 4：舱壁隔离（Bulkhead）与两级精确/语义缓存

- **舱壁隔离**：在 `t2v` 慢任务通道（并发上限 `2`）打满（P95 = `512.56 ms`）的同时，并发提交 `12` 个 `llm` 快通道任务，快通道 P95 仅为 **`15.03 ms`**（隔离有效：`True`）。
- **两级缓存**：总查询 `20` 次，Exact Hit `6` 次，Semantic Hit `5` 次，综合命中率 **`55.0%`**，节省 Token `645`；未命中平均耗时 `31.18 ms` vs 命中平均耗时 **`0.044 ms`**。

## 原始产物路径

- 机器可读元数据：`reports/runs/day1_chaos_bench/run.json`
- 完整实验 JSON：`reports/runs/day1_chaos_bench/benchmark_report.json`
- Pytest 原始输出：`reports/runs/day1_chaos_bench/pytest_stdout.txt`
