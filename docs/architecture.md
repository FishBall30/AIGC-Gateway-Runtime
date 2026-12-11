# AIGC-Gateway-Runtime 后端架构设计说明

## 1. 为什么采用双维度 RPM + TPM 限流与 Post-Completion Refund？

在 AI 推理网关中，请求到达前并不知道模型最终输出多少 Completion Tokens：
1. **预扣（Pre-Admission）**：按 `prompt_tokens + max_tokens_estimate` 在令牌桶内原子扣减 1 次 RPM 与预估 TPM，避免并发瞬间击穿下游额度。
2. **结算退还（Reconciliation Refund）**：推理完成后按真实 `usage.total_tokens` 退还多扣的配额，显著提升吞吐利用率。
3. **语义缓存旁路**：若命中精确/语义缓存，直接全额退还预扣 TPM，不消耗下游配额。

## 2. 三态熔断器如何保护 P99 尾延迟？

传统只靠 Failover 的问题是：每次请求仍会先打到已经恶化的主节点，等待 150ms–3000ms 超时或 503 后才切备节点，导致全量请求的 P95/P99 被彻底拖垮。
引入三态熔断器后：
- **CLOSED**：在滑动窗口内同时监控**错误率**与**慢调用比例**（`slow_call_threshold_ms`）。
- **OPEN**：一旦越过阈值立即熔断，在冷却期 `recovery_timeout_s` 内 **0ms 直接快速跳过坏节点**，流量直达健康备节点。
- **HALF_OPEN**：冷却期满后仅放行限量探测请求（`half_open_max_probes`），连续健康则恢复 `CLOSED`，否则立即重新 `OPEN`。

## 3. 幂等键（Idempotency-Key）与并发去重细节

针对文生视频等高成本写接口：
- 利用 SQLite WAL 主键唯一索引执行原子 `INSERT OR IGNORE` 抢锁，50 个并发重试请求中严格只有 1 个获得 `acquired` 并触发下游 GPU 计算，其余 49 个直接合并到同一个 `job_id`。
- 同时保存规范化请求体 SHA-256 指纹：若调用方复用同一个 `Idempotency-Key` 却修改了 prompt/时长参数，直接返回 **HTTP 409 Conflict**，防止静默返回错误视频。

## 4. 异步 DAG 调度与 Bulkhead 舱壁隔离

- **Kahn 拓扑排序判环**：提交时即以 $O(V+E)$ 校验循环依赖与缺失前置节点。
- **事件驱动并行扇出**：每个节点持有独立的 `asyncio.Event`，所有依赖就绪即并发投递到各自业务通道的 `asyncio.Semaphore` 隔离池，确保慢速 `t2v` 通道打满不会影响 `llm`/`tts` 快通道延迟。
