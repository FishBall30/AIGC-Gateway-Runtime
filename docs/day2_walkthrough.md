# Day 2 网关工程逐步讲解与面试追问

本页对应冲刺规划的三项工作：修复失败 EWMA、实现 OpenAI 兼容文本代理、与 CutFlow 跨进程联调。当前验收使用本地 HTTP fixture，不调用商业模型。真实 HTTP 链路与真实大模型推理是两个不同事实；最新测试与联调结果以当前提交对应的实验报告为准。

## 1. 先把调用链讲清楚

```mermaid
sequenceDiagram
    participant C as CutFlow Planner
    participant H as HTTP Gateway
    participant G as AIInferenceGateway
    participant P as LiveOpenAIProxyProvider
    participant U as 本地 HTTP Fixture
    C->>H: POST /v1/chat/completions 完整messages
    H->>H: 校验文本消息和参数类型
    H->>G: prompt + request_options
    G->>G: RPM/TPM准入、缓存、路由、熔断
    G->>P: complete / stream_complete
    P->>U: 请求真实HTTP端点
    U-->>P: choices/usage 或逐帧SSE
    P-->>G: 经边界校验的上游数据
    G-->>H: 成功响应或显式错误
    H-->>C: JSON 或逐帧flush
```

首先读 [server.py](../src/aigc_gateway/server.py) 的 `_do_post`，然后读 [router.py](../src/aigc_gateway/router.py) 的 `chat_completions` 与 `LiveOpenAIProxyProvider`，最后看 [跨进程脚本](../scripts/run_day2_e2e_bridge.py)。顺着一次请求走，比按文件顺序背类名更容易回答追问。

`CutFlow` 的 system 指令、user brief、历史 messages、temperature、response_format 和最大输出参数必须一起转发。只提取最后一条消息会丢掉“输出严格 JSON”等系统约束。网关保留 `choices[0].message.content`，因此 CutFlow 可以按标准响应字段读取分镜。模型输出格式合法仍需 CutFlow 校验镜头ID、时长、禁用词与时间线。

**能直接讲的回答：**“我接通了三个独立进程的本地链路。代理发起真正的HTTP请求，模型端是可控制的fixture；它验证协议和编排，不用于证明商业模型质量。”

## 2. EWMA：为什么失败不能让模型排名变好

`ModelProvider.update_ewma` 使用 `new = 0.3 × observation + 0.7 × old`。成功请求的 observation 是实测耗时，平滑掉偶发抖动；同一 tier 内按该分数从小到大排序。

Day 1 只有成功样本更新，连续失败的节点可能一直保留低分。第一次修复给失败样本一个 `8 × base_latency_ms` 的惩罚。但本轮继续审查发现：如果旧分数已达1000ms，而基础延迟为1ms，快速失败的惩罚值只有8ms，新的分数变成 **702.4ms**，坏节点反而升权。

现在 `record_failure_latency` 先取 `max(old, 8 × base_latency_ms, observed_failure_ms)`，再执行EWMA。由加权平均性质，失败更新不可能低于旧值；低分坏节点逐步接近惩罚下界，高分坏节点不会因“失败得快”获益。成功样本仍可降低分数。

这是一种包含失败惩罚的**路由评分**，不能当作成功请求平均时延。8倍是本原型的可解释启发式，不是行业标准或证明最优的值。熔断器还负责统计窗口、冷却和半开探测；EWMA负责候选排序，二者解决的问题不同。当前没有定期给低排名节点探测流量的后台任务；恢复必须先获得实际成功样本，不能声称会自动按固定周期探活。

面试追问可以沿四步回答：原问题 → 反例1000到702.4 → 单调不降约束 → 成功回落及熔断协作。对应回归：`test_failure_never_improves_slow_provider_rank`（普通/流式）、`test_live_failure_never_improves_slow_provider_rank`、原连续失败测试。

## 3. 缓存：键必须代表整个请求

不同租户不能共用答案；同一租户的不同system指令、历史消息、模型选择或采样参数，也不应误认为同一请求。严格分支的 namespace 包含 tenant、tier、requested model，以及完整 `[prompt, request_options]` 的规范JSON SHA-256。

本轮实际反例是 `Translate US` 与 `Translate us`，两次都传 `temperature=0`。此前缓存把 prompt 转成小写，再用只包含参数的namespace匹配，第二次误命中第一个答案。现在原始prompt字节也进入namespace摘要，大小写、空白等差异不会被严格分支归一化掉。

只要配置了 live provider，或请求带 messages/结构化参数，就使用严格精确缓存并禁用近似匹配。原来的纯模拟、无options演示仍保留归一化/语义缓存，用于教学；字符n-gram相似度不等于语义等价，不能将其直接推广到计费、权限、事实问答等敏感决策。

缓存入库和返回时还需深复制嵌套响应。否则调用方修改 `choices[0].message.content`，可能通过共享引用污染后续命中结果。新增回归既修改首次响应，也修改缓存响应，再验证缓存内容未变。

**追问：为什么不用只存最后一句话的hash？**“因为相同最后一句话在不同system/history下含义可能不同；缓存键要覆盖影响输出的输入上下文，并隔离租户。”

**追问：为什么不直接缓存所有生成请求？**“缓存改变随机生成的新鲜度；接口支持 `use_cache=false`。即使输入一致，也需业务允许复用，本原型的命中率不能推导用户满意度。”

## 4. SSE：首个已转发事件就是切流边界

普通JSON可等整个响应完成再返回；SSE必须一边从上游读行、一边向客户端写帧并 `flush()`。如果先收齐所有事件再写出去，即使Content-Type正确，也没有流式首帧收益。

本地回归使用门闩：fixture先发送一帧，然后等待客户端读到第一帧才允许结束。这直接区分逐帧透传和“最后一次性发送”，不依赖机器快慢下不稳定的几毫秒阈值。

失败处理分三类：

| 时机 | 行为 | 原因 |
| --- | --- | --- |
| 尚未转发任何上游事件 | 尝试下一健康候选；全失败返回503 | 客户端尚未接收某一模型的输出 |
| 已转发第一事件，随后中断 | 原HTTP连接输出错误事件和DONE；不切备用模型 | 避免拼接两个模型的半段答案 |
| 客户端主动断开/关闭迭代器 | 关闭上游生成器并释放响应句柄 | 避免已无人接收的持续生成/读取 |

这里的“首帧”包括role事件，边界比“第一个非空文字token”更保守。HTTP头一旦发送，无法把200改成502，因此中途错误通过SSE错误事件报告，同时增加 `gateway_stream_errors_total{status="502"}`，HTTP请求指标仍反映实际HTTP状态。客户端必须检查错误事件，不能只凭200或DONE宣布成功。

上游流必须包含合法 `choices` 列表，delta只接受文本子集；单独usage事件允许空choices。无任何choice就DONE、非法事件、缺DONE的断流均失败，不能偷偷转成成功空答案。`usage=null` 表示未知；负数、字符串或bool token数拒绝作为合法结算依据。

此前HTTP状态从SSE文本里搜索 `"status": 429`，会把模型扩展字段误当网关错误。现在只读取顶层 `error + status` 错误封装；模型choices及嵌套扩展不决定HTTP状态。SSE发生真正限流时返回429和整数 `Retry-After`。

**追问：为什么收到DONE仍不一定成功？**“DONE只表示流结束。我会检查之前是否出现错误事件、是否有有效choice、业务JSON是否通过下游校验。”

**追问：TTFT和TPOT怎么测？**“TTFT是请求发出到首个有效输出token的时间；相邻chunk间隔不必等于TPOT，因为一个chunk可能包含多个token。fixture门闩验证流式顺序，不能给出商业模型TPOT结论。”

## 5. 限流与usage：临时不足和永远装不下要区分

[rate_limiter.py](../src/aigc_gateway/rate_limiter.py) 在同一锁内检查RPM和TPM，两者都足够才同时扣减。请求完成后只退还预扣与有效usage的正差额；缓存命中退还预扣TPM，但入口RPM仍消耗，以免缓存接口本身被无限请求淹没。

本轮补充的边界：请求估算token超过桶的最大容量，无论等多久都不会装得下，返回有限Retry-After会诱导无限重试。现在返回 `request_exceeds_capacity`、`retry_after_s=None`；HTTP普通和流式均映射400、无Retry-After、零上游调用。只在桶容量足够而当前剩余不足时返回429及至少1秒的整数Retry-After。

估算token必须为正整数，拒绝0、负数、小数和bool，避免用静默钳位把无效预算变成正常请求。当前估算采用完整文本UTF-8字节量加最大输出量，是保守准入估算而非精确tokenizer。缺失或null usage不退款，也不编造账单；真实上游 `cost_usd=null`。本地模拟cost只是演示，不能用于声称真实花费。

**追问：这能严格保证供应商账单不超限吗？**“不能。它是网关准入预算；真实分词、失败后的供应商计费、重试用量及多实例共享配额还需结算账本和分布式协调。”

## 6. 自己跑一遍，并解释每一项证明了什么

```powershell
Set-Location 'D:\learning\interview_prep\projects\AIGC-Gateway-Runtime'
& .\.venv\Scripts\python.exe -m pytest tests/test_live_upstream.py tests/test_day2_http_contracts.py tests/test_rate_limiter_and_cache.py -v
# 单次健康联调需要相邻CutFlow环境中的媒体依赖：
& ..\CutFlow-Agent\.venv\Scripts\python.exe scripts/run_day2_e2e_bridge.py
# 两仓库提交干净后，完整验收自动运行全量pytest、EWMA与四种bridge：
$evidenceDir = Join-Path 'D:\learning\interview_prep\day2_evidence_staging' ('gateway-' + (Get-Date -Format 'yyyyMMddTHHmmss'))
& .\.venv\Scripts\python.exe scripts/run_day2_acceptance.py --out $evidenceDir
```

完整验收先将日志写到仓库外的新目录，避免第一个日志文件令后续子实验的Git工作区变脏。审阅输出后将整个目录复制进`reports/runs/`，用单独的日志提交保存。输出目录已存在时脚本拒绝覆盖。开发调试可显式使用`--allow-dirty --skip-tests`，其日志会如实记录脏状态和跳过测试，不能代替正式验收。

逐步练习：先找失败EWMA回归，手算反例；再看完整messages fixture收到什么；接着看门闩测试为什么能证明未聚合SSE；最后检查bridge证据中的两个源码SHA、各进程退出码、素材哈希、metrics和 `external_llm_tested=false`。不要把跑过一遍等同于自己已经能盲写。

最终提交应先提交代码，再用明确的代码SHA运行测试与实验，最后提交日志。日志的运行日期使用实际日期，不能为了Day2名称伪写未来时间。开发期间的测试错误、负面观察和未运行项保留解释，不能只剩漂亮数字。

## 7. 90秒项目回答和现场演示顺序

“我做了一个本地AI推理网关，把文本创作请求经过RPM/TPM限流、缓存、路由和熔断后交给OpenAI兼容上游，再与CutFlow创作流程跨进程联调。第二轮迭代重点是失败语义：修正快速失败反而降低EWMA的问题，按完整上下文隔离缓存，并把SSE做成真正逐帧转发。首帧前可以切换上游，首帧后中断则显式报错，不能拼接不同模型。所有模型服务测试使用本地fixture，提交和实验日志绑定源码SHA；这证明工程链路和故障边界，不代表商业模型质量或生产吞吐。”

现场顺序：打开README找到复现入口 → 展示代码SHA和对应实验目录 → 跑一个fixture链路 → 打开有效分镜与媒体产物 → 展示一个失败测试的断言 → 解释该失败为什么被拒绝或如何恢复。不要先铺陈Redis/Kafka等尚未部署的方案，让面试官先看到已实现、可运行、可追查的部分。

接口资料参考：[OpenAI Chat API](https://developers.openai.com/api/reference/resources/chat)。本项目只实现文本Chat子集，不承诺覆盖工具调用、多模态输入或所有供应商扩展参数。
