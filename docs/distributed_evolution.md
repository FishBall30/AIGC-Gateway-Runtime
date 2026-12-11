# 从本地演示到分布式服务的演进

2026-12-11：本仓库已实现单机治理与本地 HTTP 测试。下述 Redis、MySQL、Kafka/RocketMQ、GPU Worker 是待部署架构，不能作为已完成的生产经历。Lua脚本已通过 **fakeredis + Lupa真实Lua引擎的模拟契约测试**；本机没有可运行的Redis服务，尚未进行真实Redis集成或部署验证。

## 1. RPM/TPM：原子配额与热点治理

```mermaid
flowchart LR
  Client --> Auth[鉴权与租户解析]
  Auth --> Local[有上限的本地配额租约]
  Local -->|配额不足时批量申请| Redis[Redis Hash + Lua 原子双桶]
  Redis -->|带epoch及期限的配额租约| Local
  Local --> Admission[本地原子扣减租借的 RPM 与 TPM]
  Admission --> Model[模型推理]
  Model --> Ledger[按 request_id 幂等结算 usage]
  Ledger --> Redis
```

可执行脚本：[redis_dual_bucket.lua](../scripts/redis_dual_bucket.lua)。用 `EVALSHA` 加载，收到 `NOSCRIPT` 时重新加载后重试。示例参数为 RPM 容量 60、TPM 容量 60000、补充速度 1/s 与 1000/s、预扣 200 tokens、TTL 120000ms：

```bash
redis-cli --eval scripts/redis_dual_bucket.lua 'quota:{tenant-a}:pro' , 60 60000 1 1000 200 120000
```

脚本在任一维不足时不扣另一维；使用 Redis TIME，时钟倒退时不重复补充；TTL 至少覆盖完全补充时间，避免提前过期恢复满额。需求超过桶容量返回 retry_ms=-1，调用方应拒绝而非永久重试。Python对应行为是 `request_exceeds_capacity`、`retry_after_s=None`，HTTP映射400；临时不足才是429。单键避免Cluster跨slot；若加入request_id结算账本，其关联键必须使用同一hash tag。

入参需要一个键和六个参数。RPM/TPM容量、预扣cost、TTL必须是有限正整数，TTL上限2147483647ms；补充速度为有限正数。已存在的hash必须同时具备rpm/tpm/last_ms且为非负有限数，部分状态或损坏数据显式拒绝，不能默认补成满桶。上述检查都在写入前进行。

这修复了一个具体错误：小数TTL此前通过校验，脚本先HSET扣额，再执行PEXPIRE时报错，可能留下部分副作用。**Redis脚本的原子执行不代表错误回滚。** 参数预检避免这一已知路径，不能保证ACL、OOM、运行时命令失败等所有错误都会回滚。部署时还需权限、内存策略、故障审计和状态对账；当前模拟测试不验证这些基础设施行为。

这里的 Lua 只实现准入。安全退款还需要 request_id + reserved_tokens + settled 标记在同一原子操作中完成，重复结算不得重复退款；实际 usage 大于预估则记录欠额，不能截断成零并声称硬限额。缺失 usage 不能凭字数编造账单。当前 Python 版本用文本 UTF-8 字节数加最大输出量保守估计，保留未知 usage 的预扣。

高频同租户可批量租借短时本地额度，分配总量不得超过全局剩余额度。例：全局剩余1000 tokens，两个节点各预取200，中央最多再分配600；不能每节点各缓存一个1000的“副本”。预取只有通过租约协议和下游epoch校验才安全；本脚本实现中央双桶准入，尚未实现租约账本。进程丢失时不能直接相信未上报余额，需在旧epoch已失效且无法继续消费的前提下回收。热点拆分会牺牲严格全局上界，必须写清误差预算；多开Redis shard不是自动解决单租户热点。Redis故障时采用拒绝或有界本地应急配额，不能无限放行。

## 2. 幂等：数据库事实源与外部副作用

```mermaid
flowchart LR
  Request[tenant + idempotency_key + body_hash] --> Fast[Redis 快速状态缓存]
  Fast -->|缓存未命中或需核实| DB[MySQL 唯一索引与事务状态机]
  Fast -->|已有同载荷终态| Replay[返回原job与结果]
  DB --> Outbox[同事务 Outbox]
  Outbox --> Queue[消息队列]
  Queue --> Worker[Worker claim + fencing token]
  Worker --> Vendor[带业务幂等键的上游]
  Vendor --> Reconcile[回调去重与状态对账]
  Reconcile --> DB
```

唯一约束为 `(tenant_id, idempotency_key)`；同键同载荷返回同 job，不同载荷返回 409。Redis `SET NX PX` 只是优化，不是业务事实源。释放锁必须比较随机 owner token；租约过期后新 worker 与旧 worker 可能并存，靠数据库版本/fencing token 阻止陈旧写入。

状态机示例：`accepted -> queued -> running -> succeeded/failed/unknown`。外部调用超时可能已经执行，进入 unknown 后查询供应商 task_id 并对账；没有上游幂等能力时，无法承诺绝对不重复计费。Outbox 解决数据库已提交而消息未发出的窗口，消费者仍须幂等。本仓库 SQLite 并发去重测试只验证单进程期间一次 handler 调用，未验证进程崩溃后的恰好一次。

面试白板上按一次崩溃展开：worker A领取epoch=7 → 租约超时 → worker B领取epoch=8 → A迟到回写。数据库条件更新必须带 `WHERE job_id=? AND lease_epoch=7 AND status='running'`；若当前epoch已变为8，受影响行数为0，A应停止。fencing token要由数据库或真正执行副作用的一方验证，写在日志里无效；外部供应商不支持fencing时仍要业务幂等键和对账。Redis锁只做快速排除，MySQL唯一索引、body_hash和状态版本才维护事实。

## 3. 异步削峰与长任务恢复

```mermaid
flowchart LR
  API --> Topics[Kafka 或 RocketMQ 按优先级/业务分队列]
  Topics --> Lease[Worker 领取任务 + 心跳租约]
  Lease --> GPU[GPU worker pool]
  GPU --> State[持久化状态与结果对象存储]
  GPU --> Retry[有预算的指数退避与重试队列]
  Retry -->|可重试且预算未耗尽| Topics
  Retry --> DLQ[死信队列与人工回放]
  State --> Events[SSE 进度订阅]
```

一个任务有全局截止时间与 attempt budget，网络层、队列层、模型SDK不能各自无限重试。按租户公平调度和队列长度上限保护内存；不同业务队列与并发额度避免慢 T2V 吞掉改写服务。根据排队时长、GPU 利用率和冷启动时间扩缩容，不只看 CPU。消费者 ack/offset 提交必须与幂等状态联动；Kafka 事务不能自动把外部GPU调用变成 exactly once。

DAG 需持久化节点状态和依赖产物引用。失败节点应取消/标记依赖节点，不能让等待事件永久悬挂。恢复时只重做未成功且允许重试的节点；结果 URI、内容摘要、版本和过期策略一起保存。SSE 断开不等于取消长任务，取消使用单独的已鉴权接口并记录其可取消阶段。

削峰应预先选择队列容量、最大等待时间、租户公平份额和拒绝策略。任务等待时间已经超过业务截止期时，继续扩队列只会把及时拒绝变成超时。扩容触发看队列最老任务年龄、等待P95、GPU利用率及冷启动时间；分业务通道可避免慢T2V阻塞短文案，但不自动解决单通道内的长短任务公平性。消息顺序只在需要的业务键范围内保证，跨分区依赖由DAG持久状态控制。

## 4. 本地服务的实测边界

`scripts/run_day3_load_200.py` 建立 200 条本地 TCP 连接后同时放行，覆盖预热缓存、独立缓存未命中、同租户限流和三节点 DAG；输出按组和状态分开的 P50/P95/P99、成功吞吐、总完成吞吐、逐请求数据及 Prometheus 快照。底层生成任务是 sleep handler；HTTP、线程、事件循环、限流、缓存与调度真实执行。一次本地突发不证明持续 QPS、广域网性能、真实GPU容量或亿级用户承载能力。

HTTP 演示服务默认绑定 loopback，未实现生产鉴权、TLS终止、线程总数上限、持久队列、租户身份可信来源；生产入口应使用成熟 ASGI 服务、连接/队列上限与认证授权。`X-Tenant-Id` 是测试标签，不能被当成身份认证。

最新压测脚本会检查预热成功、200连接屏障、各组样本数、缓存80条全部精确命中、未缓存40条全部200、限流组同时有成功与有效Retry-After的429、40个DAG各3节点。正文超时、截断、非法JSON均记录为status=0及具体阶段；失败退出码不被吞掉。SHA和包含测试、脚本、Lua及依赖清单的文件摘要在运行前后比对。旧实验数据不能替代最新提交的正式复验；最新记录由当前提交上的验收产出。

## 5. Lua验证环境与可复现入口

本机检查结果：PATH无docker/redis-server/redis-cli，WSL只有启动器且未安装子系统，没有Redis/Memurai服务或6379监听。本轮未安装WSL/Docker，也未将模拟器描述为Redis部署。

经官方项目文档核验，使用PyPI wheel安装 `fakeredis[lua]==2.41.0`、`lupa==2.8`、`redis==8.2.0`、`sortedcontainers==2.4.0`，均已固定在requirements-repro.txt。Lupa实际使用Lua **5.5**；Redis常用内置Lua **5.1**，因此真实命令语义、版本差异、ACL、OOM、持久化、复制和集群故障仍需目标环境验证。核心运行时仍无这些依赖；它们属于可选`lua-test` extra及固定的验收环境，CI会安装并执行。

```powershell
python -m pip install -r requirements-repro.txt
python -m pytest tests/test_redis_lua_emulation.py -v
python scripts/verify_redis_lua.py --backend fake
# 仅在已明确启动的本地Redis测试实例上运行；不清空数据库：
python scripts/verify_redis_lua.py --backend real --port 6379
```

模拟回归执行真实完整Lua脚本，覆盖EVALSHA、双维扣减、拒绝不扣另一维、旧时间补充、时钟倒退钳制、超容量不创建键、小数TTL/非法参数/部分hash/坏状态不修改数据、20客户端共享FakeServer的原子准入。特意执行“SET成功后PEXPIRE小数错误”的反例，确认此模拟器保留前写副作用；这说明测试确实能揭示本次缺陷，不能代替真实Redis所有错误路径的证明。

verify脚本仅使用自己生成的UUID键并删除这些键，绝不FLUSHDB。fake输出 `real_redis_tested=false`；real连接失败会非零退出，不能记作通过。

## 资料与核验

- [OpenAI Chat API](https://developers.openai.com/api/reference/resources/chat)：核对 messages、choices、stream 和 usage 形态；本代理仅支持文本 Chat Completions 子集。
- [Redis Lua 文档](https://redis.io/docs/latest/develop/programmability/eval-intro/)：脚本执行原子性及 `EVALSHA`/脚本缓存生命周期；原子执行期间阻塞其他活动，应保持短脚本。
- [fakeredis官方文档](https://fakeredis.readthedocs.io/en/latest/)与[PyPI](https://pypi.org/project/fakeredis/)：可选lua安装、共享FakeServer、与真实Redis的已知差异。
- [Lupa PyPI](https://pypi.org/project/lupa/)：CPython嵌入真实Lua运行时；不是Redis服务。

以上接口资料核验于 2026-12-11；实际 Redis/MQ 部署和故障转移验证仍待执行。
