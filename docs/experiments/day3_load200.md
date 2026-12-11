# Day 3 计划项提前实测：200 并发 HTTP 混合请求

实际运行日期 **2026-12-11 12:30:20 +08:00**。Day 3 是原规划任务编号，不是伪写 12 月 13 日的开发经历。

- 代码 SHA：`f67eaf7a4020d2a2df24ff4cbd315086ef9b836c`；运行前工作区干净 `true`。
- 环境：Windows 11 / Python 3.12.10；命令 `python scripts/run_day3_load_200.py`。
- 测试：**24 passed in 8.38s**，包括新增 upstream fixture、SSE时序、缓存隔离、失败EWMA和非法请求校验。
- 原始证据：[run.json](../../reports/runs/20261211T123020817083+0800-load200/run.json)、[pytest stdout](../../reports/runs/20261211T123020817083+0800-load200/pytest_stdout.txt)、[Prometheus](../../reports/runs/20261211T123020817083+0800-load200/metrics.prom)。JSON 包含源码 SHA-256 和全部 200 条请求数据。

## 负载与测量口径

200 个 `asyncio.open_connection` 创建独立 TCP 连接，全部建立后统一屏障放行，无默认线程池 32 并发的限制。计时从屏障放行后的各请求发送开始，不包含连接建立。一次突发包含 80 个预热精确缓存请求、40 个独立租户未缓存请求、40 个同租户限流竞争请求及 40 个三节点 DAG。限流桶初始 100 RPM、500000 TPM，对竞争租户提前消耗 90 RPM；有限时间补充可能改变重复运行的成功/拒绝数。

网关及 HTTP 栈真实执行，模型与生成任务为本地模拟；`external_llm_tested=false`，未消耗外部模型或真实 GPU。

## 结果

| 请求组 | 状态 | 样本数 | P50 ms | P95 ms | P99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 预热缓存 | 200 | 80 | 89.492 | 109.271 | 110.564 |
| 未缓存 | 200 | 40 | 58.611 | 65.592 | 66.739 |
| 配额竞争成功 | 200 | 10 | 46.086 | 47.822 | 47.822 |
| 配额竞争拒绝 | 429 | 30 | 33.242 | 42.891 | 44.111 |
| 三节点并行 DAG | 200 | 40 | 284.801 | 559.034 | 604.157 |

分位数采用 nearest-rank，不做插值。整波完成 0.7070 秒；成功 170 个，429 为 30 个，传输和服务端错误为 0。总完成吞吐 **282.88 requests/s**，仅成功请求吞吐 **240.45 requests/s**。429 不计入成功吞吐。全部 40 个 DAG 都产生 3 个节点结果；80 个缓存组成功请求全部精确命中。

## 发现与解释边界

缓存组 HTTP P95 高于未缓存组，不能宣称此次缓存带来端到端加速。该混合突发使用 stdlib 每连接线程、统一事件循环与 Windows 调度，各组到达次序、共享 CPU/HTTP开销不同；数据只能证明本负载下的观察，尚未独立定位各项贡献。Day 1 的 0.044ms 缓存查询时间是不同层级的局部测量，不能与本表 HTTP P95 直接比较。

DAG 的 render 通道并发上限引入排队，故尾延迟显著高于简单 chat；这是 Bulkhead 容量和排队效应的可追问实例，不是故障。没有强加无来源的延迟验收阈值。

本次只是一波回环网络突发，不能外推持续QPS、真实模型TTFT、长时间内存稳定性或生产可靠性。Redis/Lua、MQ、真实上游质量和计费均不在本次实测范围。Redis集成目前状态为未运行。

## 新增行为证据

`test_http_sse_first_frame_arrives_before_upstream_done` 使用事件门闩：上游发第一帧后等待，客户端确实读到第一帧才释放上游结束信号，直接证明未缓冲完整响应。`test_stream_error_after_first_frame_never_fails_over` 验证中途断流后备用模型调用次数为零；`test_stream_fails_over_before_first_frame_and_sanitizes_error` 验证首帧前可回退且密钥不会出现在输出中。

`test_cache_isolates_tenant_and_message_history` 区分不同租户和system历史；同租户同历史的第四次调用命中。`test_ewma_penalizes_consecutive_failures` 验证连续三次失败的 EWMA 严格上升。8 个非法 HTTP 请求用例稳定返回400，没有通过断开连接掩盖异常。
