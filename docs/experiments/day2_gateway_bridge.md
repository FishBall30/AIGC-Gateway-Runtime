# 跨进程端到端联调 — 2026-12-11

Day2工作包提前完成，实际执行时间为北京时间12:38:53。
这是本地确定性HTTP fixture联调，不是外部真实LLM评测。

- Gateway代码：`f32c359845d7c16a3703a8057afc1332713e4b0f`。
- CutFlow代码：`95493dc407868d5739771871f8234947c5d7db66`。
- 两个仓库在启动前均为干净工作区。
- 环境：Windows 11、CPython 3.12.10、CutFlow独立`.venv`。
- 命令：从本仓库运行 `..\CutFlow-Agent\.venv\Scripts\python.exe scripts\run_day2_e2e_bridge.py`。
- 原始证据：[run.json](../../reports/runs/20261211T123853874855+0800-bridge/run.json)、[请求记录](../../reports/runs/20261211T123853874855+0800-bridge/upstream_requests.jsonl)、[工作流结果](../../reports/runs/20261211T123853874855+0800-bridge/workflow_result.json)、[指标](../../reports/runs/20261211T123853874855+0800-bridge/metrics.prom)。

## 已验证行为

1. fixture、Gateway、CutFlow分别运行在3个不同OS进程，通过loopback HTTP通信。
2. system/user消息、temperature=0.2及JSON输出选项完整到达上游；返回的三个`fixture_*`镜头ID保留，Planner来源均为`http`，没有静默回退。
3. 工作流完成且Critic通过，实际生成3张PNG、3段测试音、完整草稿/SRT/master WAV/AVI，并保存每个文件的字节数与SHA-256。
4. SSE第一内容帧到达51.46ms，第二内容帧401.33ms，间隔349.87ms，之后收到`[DONE]`；这证明该次响应没有攒齐后统一发送。上游人为等待350ms，这不是商业模型TTFT或TPOT。
5. `/metrics`记录chat和stream请求。测试期间只发2次上游请求：分镜规划与独立SSE探针。

## 限制及失败保留

外部模型质量、真实鉴权额度、供应商兼容性、GPU吞吐与费用均未测。媒体是分镜卡、测试音与无声AVI，音轨单独导出。临时媒体在校验和哈希后清理，公开状态中的路径规范化为`<temporary-media>`；脚本可重新生成，长期演示用CutFlow CLI的`artifacts/`输出。

早期harness把`shots`误写成`storyboard`的失败及修复后开发运行均保留于[开发诊断](bridge_development_notes.md)，不覆盖成仅成功日志。正式结果以上述两个干净SHA为准。

独立环境补充验证：Gateway新建`.venv`安装成功，`pip check`无依赖冲突，24项测试通过（8.26秒）。该代码的[GitHub Windows CI](https://github.com/FishBall30/AIGC-Gateway-Runtime/actions/runs/48714084673)也已通过。
