# Day2正式验收：失败路由、HTTP/SSE与跨进程故障矩阵

实际运行：2026-12-11 13:01:21—13:01:46，Asia/Shanghai。Day2为工作包名称，不倒填未来日期；全部上游请求发送到loopback确定性fixture，`external_llm_tested=false`。

## 版本、环境与证据

- Gateway实现Commit A：`e2c864613aaf68e123fb635ce5b5c7cd3a9950b7`。
- CutFlow实现Commit A：`29dcaf1a0aa7baac330aac9f78d9b7e949f0ecfb`。
- 父验收与四个子bridge启动时，两仓库工作区均干净。
- Windows 11 / CPython 3.12.10 / 两仓库独立`.venv`，见[依赖清单](../../reports/runs/20261211T130121046000+0800-day2-acceptance/environment.txt)。
- 命令：`.\.venv\Scripts\python.exe scripts/run_day2_acceptance.py --out D:\learning\interview_prep\day2_evidence_staging\formal\Gateway-20261211-day2`；bridge子进程使用相邻CutFlow的解释器，包含媒体依赖。
- 日志先写仓库外新目录，结束后复制进版本库，逐文件SHA-256核对一致。原始[run.json](../../reports/runs/20261211T130121046000+0800-day2-acceptance/run.json)及[pytest输出](../../reports/runs/20261211T130121046000+0800-day2-acceptance/pytest_stdout.txt)保留实际时间和被测SHA。

## 真实测试与EWMA

全量 **53项测试通过，19.84秒**，未跳过测试。包括失败路由、完整messages与选项、严格缓存大小写/深复制、HTTP/SSE边界、未知usage、首帧前后切流策略、不可等待的超容量请求、原幂等/DAG回归，以及验收脚本超时杀死子孙进程的回归。

[EWMA原始轨迹](../../reports/runs/20261211T130121046000+0800-day2-acceptance/ewma_trace.json)使用可控模拟Provider的5次连续失败：

- 初始1ms：1→3.1→4.57→5.599→6.3193→6.82351，逐步趋近8ms策略下界。
- 初始1000ms：连续5次失败均保持1000，不再因快速失败降到702.4而改善排名。
- 随后实际成功样本约14.95ms，高分Provider更新至704.4862，验证成功样本允许恢复。

该数值是带失败惩罚的路由分数，不是线上成功请求平均延迟。失败样本取`max(old_score, 8×base, observed_failure)`；8倍为本原型启发式，未宣称最优或行业标准。

## 三进程故障矩阵

每个场景都重新拉起fixture、Gateway和CutFlow三个独立进程，不共享上一个场景的缓存/熔断状态。

| fixture模式 | 实际Gateway HTTP | CutFlow结果 | 断言与证据 |
| --- | --- | --- | --- |
| healthy | chat/stream 200 | completed且Critic通过，3个fixture镜头，有真实媒体 | [run](../../reports/runs/20261211T130121046000+0800-day2-acceptance/healthy/run.json)、[请求](../../reports/runs/20261211T130121046000+0800-day2-acceptance/healthy/upstream_requests.jsonl) |
| http_error | 503 | 进程非零，checkpoint failed | `upstream_or_json_error`、无fallback、无视频；[run](../../reports/runs/20261211T130121046000+0800-day2-acceptance/http_error/run.json) |
| invalid_json | 200，content不为JSON | 进程非零，checkpoint failed | `upstream_or_json_error`、无fallback、无视频；[run](../../reports/runs/20261211T130121046000+0800-day2-acceptance/invalid_json/run.json) |
| invalid_schema | 200，JSON但分镜字段非法 | 进程非零，checkpoint failed | `invalid_storyboard_schema`、无fallback、无视频；[run](../../reports/runs/20261211T130121046000+0800-day2-acceptance/invalid_schema/run.json) |

后三项“验收通过”表示**正确拒绝了错误输入**，不表示工作流生成成功。脚本同时核对fixture模式、预定响应状态、实际Gateway HTTP指标及Planner错误类别，避免一次网络错误被冒充成Schema校验通过。

健康模式共2次上游调用：分镜请求和SSE探针。首个内容帧42.5954ms，末内容帧392.7531ms，间隔350.1577ms，随后DONE。fixture人为等待350ms；这验证了分时传送，不能当作商业模型TTFT/TPOT或GPU速度。另有单测门闩证明第一帧先于上游完成，避免只依赖时间阈值。

## 修复与实验审查

- 失败惩罚加入旧EWMA下界；模拟/HTTP/流式错误共享该约束。
- 严格请求缓存覆盖原始prompt、完整messages/选项、模型和租户，保留大小写；入库/返回深复制避免嵌套响应污染。
- SSE只支持明确的文本子集，拒绝畸形/空流；首个已转发事件之后不换模型；HTTP状态读取顶层错误封装，不搜索模型文本中的status数字。
- 缺失/null usage为未知，不据此编造退款；负数/bool等非法值拒绝。
- 单次估算超过桶最大容量返回400，无Retry-After；当前剩余不足才返回429及整数Retry-After。
- 临时目录用ExitStack确保先停止并等待子进程，再删除SQLite文件；外层超时终止整个自建进程树，原始诊断保留。

开发阶段曾有新增限流测试的断言插入位置错误，出现NameError；调整测试结构后复验通过，未降低业务判据。两个开发预演分别保留在[首次矩阵](../../reports/runs/20261211T125519236564+0800-day2-development/run.json)和[审查后矩阵](../../reports/runs/20261211T130026085849+0800-day2-development/run.json)，均明确脏工作区且跳过全量pytest，不计为正式验收。

## 限制与演示

逐步实现原理、命令、90秒项目回答与追问见[day2_walkthrough.md](../day2_walkthrough.md)。文本代理不是所有OpenAI接口的完整实现；商业模型质量、真实计费、多实例Redis/MQ、生产容量均未验证。本轮没有重做或更新此前200连接性能结论，其旧报告继续绑定旧源码SHA。
