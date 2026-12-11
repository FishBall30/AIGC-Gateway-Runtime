# AIGC-Gateway-Runtime

> 面向亿级用户创作产品（剪映 / CapCut / 即梦 / 醒图）的**高并发 AI 推理网关与异步 AIGC 长任务 DAG 调度中台**。

[![Python 3.11+](https://img.shields.io/badge/python-3.11+-blue.svg)](https://www.python.org/downloads/)
[![Zero Core Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-brightgreen.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## 1. 为什么做这个中台项目

AIGC 能力（文生视频 T2V、图生视频 I2V、AI 配音 TTS、文案改写、智能剪辑）与传统 CRUD 后端有本质差异：
1. **不能只按 QPS 限流**：一个 32k 上下文规划请求消耗的算力是一个短文案请求的近百倍，必须做 **RPM + TPM 双维度原子令牌桶限流** 与 **完成后 Token 差额退还**。
2. **下游模型天然抖动**：单一模型商在高峰期可能出现高失败率或长尾延迟，必须引入 **EWMA 延迟感知路由 + 三态熔断器（Closed / Open / Half-Open）+ 主备自动 Failover**。
3. **长耗时异步与防重复扣费**：文生视频耗时 10s–120s，不能阻塞 HTTP 线程，且弱网重试极易造成重复 GPU 扣费，必须通过 **SQLite WAL 原子 `Idempotency-Key` + 载荷指纹 409 冲突检测 + 异步状态机 + 指数退避 Full Jitter + 死信队列（DLQ）** 保障恰好一次执行。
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
    CB --> UP["上游模型集群<br/>Doubao / DeepSeek / OpenAI"]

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
# 1) 运行完整单元测试与实测 HTTP/SSE 集成测试
PYTHONPATH=src pytest -v

# 2) 复现 4 组混沌与性能压测实验（DAG 加速比 / 熔断收益 / 50并发幂等风暴 / 舱壁隔离+语义缓存）
PYTHONPATH=src python -m aigc_gateway.cli bench

# 3) 启动本地 AI 推理网关与异步 AIGC 调度服务
PYTHONPATH=src python -m aigc_gateway.cli serve --host 127.0.0.1 --port 8088
```

## 5. 实验记录与迭代路线

- **Day 1（2026-12-11）**：完成 AI 推理网关核心治理组件（RPM/TPM 限流、三态熔断、两级语义缓存、智能路由与 SSE 流式）、异步 AIGC DAG 调度与幂等中台、HTTP 服务与 4 组混沌压测（实测数据见 `docs/experiments/day1_chaos_benchmark.md` 与 `reports/runs/day1_chaos_bench/`）。
- **Day 2（计划）**：对接真实上游 OpenAI 兼容端点（Doubao Ark / DeepSeek）并与 `CutFlow-Agent` 联调端到端流量，补充真实 TTFT/TPOT 与 Cost 监控报表。
- **Day 3（计划）**：补充高并发压力测试（200 并发连接）与 Redis 分布式限流/幂等演进方案对比文档。
