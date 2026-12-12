# AIGC-Gateway-Runtime

**12月12日新增证据**：[隔离EWMA的熔断恢复对照](docs/experiments/controlled_breaker_2026-12-12.md)。干净实现`582ba56`上79项测试通过；固定故障轨迹中，主节点失败计数11→6，备用调用11→13，保留恢复滞后的代价。使用真实CB方法和逻辑时间/结果标签，不是网络时延评测；昨日零次开启的负面结果保留。

**复现与交付入口**：[Windows独立环境](docs/reproduce_windows.md) · [三进程联调实测](docs/experiments/day2_gateway_bridge.md) · [200连接实测](docs/experiments/day3_load200.md)。外部LLM未测；本地HTTP与调度链路真实执行，上游质量/计费使用明确的测试替身。

**Day3与最终验收**：[200连接、Lua契约与面试追问](docs/day3_walkthrough.md) · [三张分布式演进图](docs/distributed_evolution.md)。`scripts/run_final_acceptance.py --out <仓库外新目录>` 聚合全套测试、200连接、四种三进程联调、Lua执行与四组混沌实验，前后核对两个仓库的代码SHA与源文件摘要。Redis脚本通过 fakeredis + Lupa 执行，尚未验证真实Redis服务。

[最终正式报告](docs/experiments/day3_final_acceptance_2026-12-11.md)：2026-12-11在干净实现 `dae3047` 上 **76项测试通过（20.15秒，无警告）**；200条真实TCP连接得到170个HTTP200、30个预期429、0个异常，四种三进程联调全部符合预期。Lua5.5模拟契约及四组本地混沌实验通过，运行前后两仓库源码摘要一致。完整逐请求和失败日志随报告归档。

本轮保留两项负面观察：缓存组HTTP P95为64.045ms，高于未缓存组39.541ms；混沌开/关熔断两组均只调用坏主节点一次、熔断打开次数均为0，EWMA已将流量转走，因此该次实验**不能证明熔断带来收益**。状态机正确性由独立回归检查。成功吞吐263.63 requests/s仅为一次本机短突发，不代表持续容量。

**Day2逐项验收**：[代码原理、命令与追问](docs/day2_walkthrough.md)。`scripts/run_day2_acceptance.py`执行全量测试、失败EWMA轨迹，以及正常响应/HTTP 503/非法JSON/非法分镜结构四种三进程联调。固定失败惩罚不会再降低故障节点的已有EWMA；HTTP文本代理检查上游结构、隔离严格缓存语义，并区分可等待限流与永远装不下的请求。

[Day2正式报告](docs/experiments/day2_acceptance_2026-12-11.md)：**53项测试通过**，四种三进程场景均符合预期；三个故障场景明确failed、无静默回退、无视频输出。被测代码、原始日志及失败归因均可追溯。

> 创作 Agent 面试实战：**单机 AI 推理网关与异步 AIGC 长任务 DAG 调度原型**。围绕大规模创作产品的工程问题设计，尚无生产规模或真实 GPU 容量验证。

[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![Zero Core Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## 1. 为什么做这个中台项目

AIGC 能力（文生视频 T2V、图生视频 I2V、AI 配音 TTS、文案改写、智能剪辑）与传统 CRUD 后端有本质差异：
1. **不能只按 QPS 限流**：长上下文规划和短文案请求的token预算、时延与资源占用差异很大，本原型使用 **RPM + TPM 双维度原子令牌桶限流** 与 **完成后 Token 差额退还**；资源倍数需要在具体模型上实测。
2. **下游模型天然抖动**：单一模型商在高峰期可能出现高失败率或长尾延迟，必须引入 **EWMA 延迟感知路由 + 三态熔断器（Closed / Open / Half-Open）+ 主备自动 Failover**。
3. **长耗时异步与防重复执行**：通过 **SQLite WAL 原子 `Idempotency-Key` + 载荷指纹 409 冲突检测 + 异步状态机 + 指数退避 Full Jitter + 死信队列（DLQ）** 合并单进程内重复提交。进程崩溃、外部执行后超时与供应商计费需要额外对账机制，不能据此保证端到端恰好一次。
4. **多业务隔离与链路加速**：慢速 T2V 队列不能打垮快响应的改写/配音服务（**Bulkhead 舱壁隔离**），同一创作请求内的多镜头生成与配音必须通过 **异步 DAG 扇出/扇入并行调度** 压低端到端延迟。

## 2. 系统架构

```mermaid
flowchart LR
    C["客户端 / CutFlow-Agent"] --> HTTP["HTTP/1.1 + SSE Gateway Server<br/>/v1/chat/completions | /v1/aigc/jobs | /v1/aigc/dag | /metrics"]
    HTTP --> RL["Dual-Dimension RateLimiter<br/>RPM + TPM 令牌桶 + Token退还"]
    RL --> CACHE["Two-Tier Cache<br/>Exact SHA-256 + Semantic N-gram Cosine"]
    CACHE -- "Hit" --> HTTP
    CACHE -- "Miss" --> ROUTER["Smart Model Router<br/>复杂度分级 + EWMA延迟路由 + Failover"]
    ROUTER --> CB["Three-State Circuit Breaker<br/>CLOSED / OPEN / HALF_OPEN"]
    CB --> UP["默认模拟 Provider / 可配置真实文本 Chat 上游"]

    HTTP --> IDEM[("SQLite WAL Idempotency Store<br/>并发锁 + 载荷指纹 409 检测")]
    IDEM --> DAG["Async DAG Scheduler<br/>Kahn拓扑判环 + 并发扇出扇入"]
    DAG --> BH["Bulkhead 隔离池<br/>t2v | i2v | tts | llm | render + Backoff/Jitter + DLQ"]
    HTTP -.-> OBS["Observability<br/>TraceID + Prometheus /metrics"]
```

## 3. 核心模块

```text
AIGC-Gateway-Runtime/
├── src/aigc_gateway/
│   ├── rate_limiter.py      # RPM+TPM 双维原子令牌桶（支持 Token 退还）+ 精确滑动窗口限流器
│   ├── circuit_breaker.py   # 三态熔断器（失败率 + 慢调用双阈值、半开探测自动恢复）
│   ├── semantic_cache.py    # 两级精确 SHA-256 + 语义余弦 LRU/TTL 缓存与 Token 节省统计
│   ├── router.py            # 复杂度分级 + EWMA 延迟感知路由 + 自动 Failover + SSE 流式 TTFT/TPOT
│   ├── idempotency.py       # SQLite WAL 原子幂等锁、并发合并、载荷指纹 409 Conflict 检测
│   ├── task_runtime.py      # Bulkhead 舱壁隔离、异步状态机、Full Jitter 重试、DLQ、异步 DAG 调度器
│   ├── observability.py     # TraceID/Span 记录与 Prometheus 0.0.4 文本指标导出
│   ├── server.py            # 零依赖多线程 HTTP/1.1 + 独立 asyncio Loop 网关服务（真 SSE 流式）
│   ├── benchmark.py         # 4 组混沌与并发压测实验套件
│   └── cli.py               # CLI：serve / bench
├── tests/                   # 限流、缓存、熔断、幂等、DAG 判环、DLQ、实测 HTTP+SSE 集成测试
├── scripts/                 # 可复现压测验证脚本（绑定 Git SHA 与原始 stdout 留档）
├── docs/                    # 架构设计、实验报告与每日开发日志
└── reports/runs/            # 机器可读 JSON 压测数据与原始运行日志
```

## 4. 快速开始

```bash
# 0) 固定验收依赖（核心服务仍只依赖标准库）
python -m pip install -r requirements-repro.txt
python -m pip install --no-build-isolation -e .
# 1) 运行完整单元测试与实测 HTTP/SSE 集成测试
PYTHONPATH=src pytest -v

# 2) 复现 4 组混沌与性能压测实验（DAG 加速比 / 熔断收益 / 50并发幂等风暴 / 舱壁隔离+语义缓存）
PYTHONPATH=src python -m aigc_gateway.cli bench

# 3) 启动本地 AI 推理网关与异步 AIGC 调度服务
PYTHONPATH=src python -m aigc_gateway.cli serve --host 127.0.0.1 --port 8088
```

## 5. 实验记录与迭代路线

- **Day 1（2026-12-11）**：完成 AI 推理网关核心治理组件（RPM/TPM 限流、三态熔断、两级语义缓存、智能路由与 SSE 流式）、异步 AIGC DAG 调度与幂等中台、HTTP 服务与 4 组混沌压测（实测数据见 `docs/experiments/day1_chaos_benchmark.md` 与 `reports/runs/day1_chaos_bench/`）。
- **Day 2/3工程工作包（12月11日提前完成）**：OpenAI兼容文本HTTP/SSE代理、CutFlow本地fixture联调、200连接压测与Redis/Lua分布式演进文档，详见下节。
- **12月12/13日**：继续真实复验与问题闭环。外部LLM质量、供应商TTFT/TPOT/费用和Redis/MQ部署保留未验证，不将设计文档当作生产成果。

## 6. 2026-12-11 提前完成的 Day 2/3 工程增量

以上 Day 1 历史保留；工程增量的实际实现与运行日期是 12 月 11 日，不预写未来日期，也不倒签 Commit。

- `LiveOpenAIProxyProvider` / 别名 `OpenAICompatibleUpstreamProvider`：文本 Chat Completions HTTP 代理，保留 system/user/assistant 消息、temperature、response_format 与最大输出参数。OpenAI、DeepSeek、Ark 等端点需由用户设置兼容 base URL 和模型名；未配置时始终使用明确的模拟模式。
- SSE 逐帧转发与 flush；本地 fixture 测试证明首块在上游结束前已被客户端收到。首块之前可切换上游；输出开始后出现错误则终止并报告错误，不能混接另一模型的回答。
- 失败 EWMA 惩罚 + 熔断协作；缓存按 tenant/model/完整 messages 和参数隔离，带消息历史时禁用近似匹配。`X-Tenant-Id` 只是本地演示标签，不是鉴权。
- 200 条 TCP 连接屏障同时放行的混合压测；按缓存、未缓存、限流、DAG 及 HTTP 状态分别输出 P50/P95/P99。原始证据记录 SHA、source hashes、测试stdout、逐请求结果、运行环境和指标快照。
- [分布式演进方案](docs/distributed_evolution.md)及 [Redis 双桶 Lua](scripts/redis_dual_bucket.lua)。Redis/MQ/GPU 集群没有部署验证，不能作为已落地生产能力。

Windows 复现（在仓库目录，Python 3.11+）：

```powershell
$env:PYTHONPATH="src"
python -m pytest -q
python scripts/run_day3_load_200.py
# 使用已在本地设置的 OPENAI_API_KEY、OPENAI_BASE_URL、OPENAI_MODEL：
python -m aigc_gateway.cli serve --live-upstream --host 127.0.0.1 --port 8088
```

`--live-upstream` 未配置必要环境变量会失败，绝不悄悄退回模拟并声称真实模型成功。密钥仅从环境读取，不进入日志。模拟上游不是豆包/DeepSeek的真实调用；Day 1 的 GPU 计费数字实为 sleep handler 调用计数，缓存加速是本机模拟负载结果。外部模型质量与账单需单独实测。

HTTP 代理是文本 Chat Completions 子集，未支持工具调用、图片/语音输入、全量 OpenAI 参数和生产身份鉴权。响应保留上游 choices/usage，未知 usage 不伪造、未知 cost 为 null。`auto/fast/pro` 是路由提示，live provider 映射至配置的具体模型。压测服务为 stdlib ThreadingHTTPServer，适合本地学习与验证，不能据一次突发压测推出持续容量。

### 首轮200连接实测（保留历史）

[完整报告](docs/experiments/day3_load200.md)：2026-12-11，干净提交 `f67eaf7`，24 项测试通过。200条真实TCP连接屏障放行，170成功、30预期429、0传输或服务器错误；成功吞吐240.45 requests/s。

| 组别（均为本地模拟模型） | n | HTTP P95 ms | HTTP P99 ms |
| --- | ---: | ---: | ---: |
| 精确缓存成功 | 80 | 109.271 | 110.564 |
| 未缓存成功 | 40 | 65.592 | 66.739 |
| 限流拒绝429 | 30 | 42.891 | 44.111 |
| 三节点DAG成功 | 40 | 559.034 | 604.157 |

混合并发中缓存组HTTP尾延迟更高，保留负面观察；这不是缓存查找微基准，不能据此宣称端到端加速。Day 1历史报告与本表负载、计时层级不同。
