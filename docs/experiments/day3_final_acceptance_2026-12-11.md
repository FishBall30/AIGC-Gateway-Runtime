# Day3最终验收：200连接、跨服务故障矩阵、Lua契约与混沌回归

实际运行时间为 **2026-12-11 16:10:42.778205—16:11:16.061637，Asia/Shanghai**。Day3是规划工作包名称；代码、实验与日志均使用真实日期，不倒填12月13日。全部验收通过，但结果只覆盖本地原型与明确的模拟后端，不代表商业模型效果或生产容量。

## 版本、环境与证据链

- Gateway代码提交：`dae3047d98f930adc4c6bd3a66825cc0e101426d`。
- CutFlow代码提交：`e8eae5d10d0652b5a9e9aa02c31fbb455c104bbb`。
- 两仓库开始时均为干净工作区；最终聚合脚本重新核对两仓库SHA和源码摘要，`source_unchanged_during_run=true`。负载子报告另存运行前后SHA及逐文件SHA-256，二者相同。
- 环境：Windows 11 `10.0.26300`、CPython `3.12.10`、各仓库独立`.venv`；[依赖快照](../../reports/runs/20261211-final-acceptance/bridge_matrix/environment.txt)与固定依赖文件共同界定复现环境。
- 原始证据包含52个文件；[聚合run.json](../../reports/runs/20261211-final-acceptance/run.json)记录四阶段命令、退出码、时间、环境与源码摘要。数据先写仓库外新目录，正式运行结束后才归档；报告提交与被测代码提交不同，不能用报告提交SHA替代上述被测SHA。
- `external_llm_tested=false`、`actual_redis_server_tested=false`。上游为回环HTTP fixture；生成素材为分镜卡、测试音及本地合成预览；Lua使用Redis模拟器与嵌入式Lua引擎。

本次命令（在Gateway仓库目录）：

```powershell
& .\.venv\Scripts\python.exe scripts\run_final_acceptance.py --out D:\learning\interview_prep\final_evidence_staging\formal\Gateway-20261211-final
```

复跑时使用不存在的新输出目录，保持两个仓库代码已提交且干净，并安装各自固定依赖。命令会实际执行全量测试、200连接波次、四种桥接、Lua契约和四组混沌实验；不要覆盖旧失败记录。

## 全量测试与200条真实连接

[全量pytest原始输出](../../reports/runs/20261211-final-acceptance/load200/pytest_stdout.txt)：**76 passed in 20.15s，无警告、无跳过**。覆盖原限流/缓存/路由/熔断/幂等/DAG、HTTP/SSE、上游错误、证据进程清理，以及本轮压测判据与Lua模拟契约。

200个异步客户端先建立真实TCP连接，全部到达屏障后才同时发送。不是将200个阻塞调用放入默认32线程池。预热单独执行且必须成功，不计入200个样本。负载包含80个精确缓存请求、40个不同未缓存请求、40个限流租户请求、40个三节点DAG请求；DAG返回三个已完成节点的结果，不仅验证已接受提交。

[负载原始结果](../../reports/runs/20261211-final-acceptance/load200/run.json)与[Prometheus快照](../../reports/runs/20261211-final-acceptance/load200/metrics.prom)：屏障释放时连接数 **200**；**170个HTTP 200、30个HTTP 429、0个传输或服务器错误**。全部11项检查为true，包括样本数完整、缓存组每条EXACT、未缓存组每条MISS、429具有正整数Retry-After、40个DAG全部完成，以及测试和源码一致性检查。

| 组别与HTTP状态 | n | P50 ms | P95 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: |
| 精确缓存成功 `warm_cache:200` | 80 | 52.619 | 64.045 | 65.053 |
| 未缓存成功 `uncached:200` | 40 | 34.878 | 39.541 | 39.982 |
| 限流租户获准 `limited:200` | 10 | 26.143 | 27.230 | 27.230 |
| 限流拒绝 `limited:429` | 30 | 21.148 | 24.631 | 24.846 |
| 三节点DAG成功 `dag:200` | 40 | 266.977 | 539.784 | 584.635 |

单波耗时 **0.6448秒**，总完成吞吐 **310.16 requests/s**（含预期429），成功吞吐 **263.63 requests/s**（仅170个HTTP 200）。分位数采用nearest-rank；单请求延迟从屏障放行后计至完整响应体接收，不包含建连等待。分母、429和DAG分别展示，不能把快速拒绝混入成功请求而宣称尾延迟降低。小组样本少，例如40个样本的P99就是本组最大值。

**保留负面结果**：缓存组P95为64.045ms，高于未缓存组39.541ms。本次测量是混合并发下的端到端HTTP延迟，不是缓存查找微基准；没有隔离调度、排队与服务线程影响，不能推断缓存本身更慢，也不能宣称本波缓存提升端到端性能。一波回环网络和sleep handler负载不能外推持续QPS、线上P99或生产SLO。

压测脚本现在拒绝“缓存组全429仍因空集合all()而通过”等假绿；warmup失败会退出波次，连接/响应头/正文/关闭异常保留错误类别和阶段，正文读取有超时，pytest失败仍保存run.json与原始输出。这些失败分支有回归覆盖。

## 四种跨进程桥接与EWMA复验

[桥接父报告](../../reports/runs/20261211-final-acceptance/bridge_matrix/run.json)明确 `pytest_skipped=true`：该阶段使用`--skip-tests`避免重复跑同一套测试，**全量76项由此前load200在同一个未变化的Gateway SHA上提供**。不能把跳过解释为没有验证，也不能重复计数为152项。

| fixture模式 | 上游调用数 | 工作流真实结果 | 验收结果 |
| --- | ---: | --- | --- |
| [healthy](../../reports/runs/20261211-final-acceptance/bridge_matrix/healthy/run.json) | 2 | 3镜头、Critic通过，生成媒体并校验哈希；另测SSE | passed |
| [http_error](../../reports/runs/20261211-final-acceptance/bridge_matrix/http_error/run.json) | 1 | HTTP503导致非零退出，checkpoint failed，`upstream_or_json_error` | 正确拒绝，passed |
| [invalid_json](../../reports/runs/20261211-final-acceptance/bridge_matrix/invalid_json/run.json) | 1 | HTTP成功但文案不是JSON，非零退出，`upstream_or_json_error` | 正确拒绝，passed |
| [invalid_schema](../../reports/runs/20261211-final-acceptance/bridge_matrix/invalid_schema/run.json) | 1 | JSON分镜字段非法，非零退出，`invalid_storyboard_schema` | 正确拒绝，passed |

每个场景都启动fixture、Gateway、CutFlow三个独立进程，并保存请求、workflow结果、进程日志与metrics。后三项均断言无fallback、无视频导出；它们的passed表示错误被正确处理，不表示生成成功。

健康模式首内容帧 **30.0249ms**，末内容帧 **380.2442ms**，间隔 **350.2193ms**，DONE在 **380.7708ms**到达。fixture人为等待350ms，这验证逐段传输，不是商业模型TTFT/TPOT。单测另用门闩证明首块在上游结束前到达。临时媒体在校验并记录大小/哈希后删除；报告中的媒体路径是本次临时产物标识，需重跑脚本生成，不能当成仓库内永久媒体链接。

[EWMA轨迹](../../reports/runs/20261211-final-acceptance/bridge_matrix/ewma_trace.json)：低初始分数在5次失败后从1→3.1→4.57→5.599→6.3193→6.82351；初始1000连续失败均保持1000，没有因快速失败而降分。高分节点随后成功样本15.72ms，使分数回到约704.71723。EWMA是带启发式惩罚的路由分数，不是纯成功延迟均值。

## Lua：执行了真实脚本，环境仍是模拟器

[Lua smoke原始JSON](../../reports/runs/20261211-final-acceptance/lua_contract.stdout.txt)显示双维扣减、小数TTL拒绝且不写、超容量不可重试且不写，三项均通过。脚本SHA-256为`bf5bf3274ff30808488cea265bbeae89c7b98300b25badc686b60e302dc6c744`。

环境为`fakeredis 2.41.0`＋`lupa 2.8`＋`redis client 8.2.0`，实际嵌入Lua **5.5**，`real_redis_tested=false`。全量pytest还验证完整脚本的EVAL/EVALSHA、两个桶拒绝时不误扣、补充与时钟倒退、部分Hash/非法状态拒绝、20客户端共享FakeServer并发，以及“先SET后PEXPIRE错误仍留下写入”的反例。Lua原子执行不等于错误回滚；参数预检修复已知写后报错窗口，不承诺ACL/OOM等错误自动回滚。

没有安装或运行真实Redis服务。Redis通常使用的Lua版本、命令细节、持久化、复制、集群与部署故障仍未验证。三张[分布式演进图](../distributed_evolution.md)和租约/fencing/Outbox是设计说明，不能说已部署MySQL/Kafka/GPU集群。

## 四组混沌回归：保留未证明收益的结果

[混沌原始JSON](../../reports/runs/20261211-final-acceptance/chaos.json)含四组实验，聚合脚本的功能不变量全部通过。

| 实验 | 本次观察 | 可支持的结论与边界 |
| --- | --- | --- |
| 6节点DAG | 串行431.58ms、并行183.81ms，比例2.35 | 本地模拟handler的依赖调度有效；不是GPU推理提速承诺 |
| 混沌路由对照 | 开/关熔断均40/40成功、`primary_calls=1`、`primary_failures=1`、`backup_calls=40`、`breaker_open_trips=0` | EWMA失败惩罚已让后续流量避开坏主节点；本次没有触发熔断，不能声称测出了熔断收益 |
| 50并发幂等 | 唯一job_id=1、提交1、合并49、重放同job、冲突409、终态SUCCEEDED | 模拟handler只执行1次；原始兼容字段`actual_gpu_executions=1`实际是mock计数，不是真实GPU计费 |
| 舱壁隔离与缓存 | t2v P95=492.29ms，llm P95=15.07ms；20次查找6精确＋5语义＋9未命中，命中率55% | 本地业务通道隔离；缓存微基准命中均值0.032ms、未命中31.0ms，与上方HTTP混合波次层级不同 |

混沌对照中不开熔断P95为32.10ms、开熔断为32.11ms；不能把极小差异包装成优化。Day1的熔断收益仅属于旧代码和旧实验，本轮路由策略变化后已不再隔离该变量。熔断三态、慢调用与探测恢复由独立测试验证；若要重新量化收益，需单独设计固定路由/相同请求轨迹的控制实验，不能从本次零次开启推出。

## 开发过程、复现限制与讲解入口

[开发预演](../../reports/runs/20261211-final-development/run.json)为脏工作区，原始pytest是 **76 passed, 1 warning in 20.85s**；Windows本地`taskkill`输出被当UTF-8解码导致读取线程警告。随后按本地编码解码原始字节，保留不可解码内容的转义，正式干净代码运行不再出现警告。开发记录原样保留，不拿正式结果覆盖它。

开发预演与正式波次均为170成功/30限流，但缓存P95分别163.649ms和64.045ms，DAG P95分别547.329ms和539.784ms。这进一步提醒短波次存在调度波动；两次还跨了验收清理修复，不能当严格同SHA重复实验，也不能挑较好数字称稳定性能。

本次完成工程验收与材料交付，未替本人完成算法盲写、面试口述或产品体验。实现原理与追问见[Day2讲解](../day2_walkthrough.md)、[Day3讲解](../day3_walkthrough.md)。商业模型质量/费用、真实Redis/MQ部署、故障切换与持续负载容量仍明确未测。
