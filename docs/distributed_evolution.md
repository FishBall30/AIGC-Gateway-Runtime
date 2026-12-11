# 从本地演示到分布式服务的演进

2026-12-11：本仓库已实现单机治理与本地 HTTP 测试。下述 Redis、MySQL、Kafka/RocketMQ、GPU Worker 是待部署架构，不能作为已完成的生产经历；Lua 脚本已提供，但本机尚未运行 Redis 集成测试。

## 1. RPM/TPM：原子配额与热点治理

```mermaid
flowchart LR
  Client --> Auth[鉴权与租户解析]
  Auth --> Local[有上限的本地配额租约]
  Local --> Redis[Redis Hash + Lua 原子双桶]
  Redis --> Admission[同时扣减 RPM 与预估 TPM]
  Admission --> Model[模型推理]
  Model --> Ledger[按 request_id 幂等结算 usage]
  Ledger --> Redis
```

可执行脚本：[redis_dual_bucket.lua](../scripts/redis_dual_bucket.lua)。用 `EVALSHA` 加载，收到 `NOSCRIPT` 时重新加载后重试。示例参数为 RPM 容量 60、TPM 容量 60000、补充速度 1/s 与 1000/s、预扣 200 tokens、TTL 120000ms：

```bash
redis-cli --eval scripts/redis_dual_bucket.lua 'quota:{tenant-a}:pro' , 60 60000 1 1000 200 120000
```

脚本在任一维不足时不扣另一维；使用 Redis TIME，时钟倒退时不重复补充；TTL 至少覆盖完全补充时间，避免提前过期恢复满额。需求超过桶容量返回 retry_ms=-1，调用方应拒绝而非永久重试。单键避免 Cluster 跨 slot；若加入 request_id 结算账本，其关联键必须使用同一 hash tag。

这里的 Lua 只实现准入。安全退款还需要 request_id + reserved_tokens + settled 标记在同一原子操作中完成，重复结算不得重复退款；实际 usage 大于预估则记录欠额，不能截断成零并声称硬限额。缺失 usage 不能凭字数编造账单。当前 Python 版本用文本 UTF-8 字节数加最大输出量保守估计，保留未知 usage 的预扣。

高频同租户可批量租借短时本地额度，分配总量不得超过全局剩余额度。进程丢失时未消费额度等租约到期再回收，使用 epoch/fencing token 防旧节点重复消费。热点拆分会牺牲严格全局上界，必须写清误差预算；多开 Redis shard 不是自动解决单租户热点。Redis 故障时采用拒绝或有界本地应急配额，不能无限放行。

## 2. 幂等：数据库事实源与外部副作用

```mermaid
flowchart LR
  Request[tenant + idempotency_key + body_hash] --> Fast[Redis 快速状态缓存]
  Request --> DB[MySQL 唯一索引与事务状态机]
  DB --> Outbox[同事务 Outbox]
  Outbox --> Queue[消息队列]
  Queue --> Worker[Worker claim + fencing token]
  Worker --> Vendor[带业务幂等键的上游]
  Vendor --> Reconcile[回调去重与状态对账]
  Reconcile --> DB
```

唯一约束为 `(tenant_id, idempotency_key)`；同键同载荷返回同 job，不同载荷返回 409。Redis `SET NX PX` 只是优化，不是业务事实源。释放锁必须比较随机 owner token；租约过期后新 worker 与旧 worker 可能并存，靠数据库版本/fencing token 阻止陈旧写入。

状态机示例：`accepted -> queued -> running -> succeeded/failed/unknown`。外部调用超时可能已经执行，进入 unknown 后查询供应商 task_id 并对账；没有上游幂等能力时，无法承诺绝对不重复计费。Outbox 解决数据库已提交而消息未发出的窗口，消费者仍须幂等。本仓库 SQLite 并发去重测试只验证单进程期间一次 handler 调用，未验证进程崩溃后的恰好一次。

## 3. 异步削峰与长任务恢复

```mermaid
flowchart LR
  API --> Topics[Kafka 或 RocketMQ 按优先级/业务分队列]
  Topics --> Lease[Worker 领取任务 + 心跳租约]
  Lease --> GPU[GPU worker pool]
  GPU --> State[持久化状态与结果对象存储]
  GPU --> Retry[有预算的指数退避与重试队列]
  Retry --> DLQ[死信队列与人工回放]
  State --> Events[SSE 进度订阅]
```

一个任务有全局截止时间与 attempt budget，网络层、队列层、模型SDK不能各自无限重试。按租户公平调度和队列长度上限保护内存；不同业务队列与并发额度避免慢 T2V 吞掉改写服务。根据排队时长、GPU 利用率和冷启动时间扩缩容，不只看 CPU。消费者 ack/offset 提交必须与幂等状态联动；Kafka 事务不能自动把外部GPU调用变成 exactly once。

DAG 需持久化节点状态和依赖产物引用。失败节点应取消/标记依赖节点，不能让等待事件永久悬挂。恢复时只重做未成功且允许重试的节点；结果 URI、内容摘要、版本和过期策略一起保存。SSE 断开不等于取消长任务，取消使用单独的已鉴权接口并记录其可取消阶段。

## 4. 本地服务的实测边界

`scripts/run_day3_load_200.py` 建立 200 条本地 TCP 连接后同时放行，覆盖预热缓存、独立缓存未命中、同租户限流和三节点 DAG；输出按组和状态分开的 P50/P95/P99、成功吞吐、总完成吞吐、逐请求数据及 Prometheus 快照。底层生成任务是 sleep handler；HTTP、线程、事件循环、限流、缓存与调度真实执行。一次本地突发不证明持续 QPS、广域网性能、真实GPU容量或亿级用户承载能力。

HTTP 演示服务默认绑定 loopback，未实现生产鉴权、TLS终止、线程总数上限、持久队列、租户身份可信来源；生产入口应使用成熟 ASGI 服务、连接/队列上限与认证授权。`X-Tenant-Id` 是测试标签，不能被当成身份认证。

## 资料与核验

- [OpenAI Chat API](https://developers.openai.com/api/reference/resources/chat)：核对 messages、choices、stream 和 usage 形态；本代理仅支持文本 Chat Completions 子集。
- [Redis Lua 文档](https://redis.io/docs/latest/develop/programmability/eval-intro/)：脚本执行原子性及 `EVALSHA`/脚本缓存生命周期；原子执行期间阻塞其他活动，应保持短脚本。

以上接口资料核验于 2026-12-11；实际 Redis/MQ 部署和故障转移验证仍待执行。
