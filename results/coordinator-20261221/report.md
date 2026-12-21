# MosaicOS 中心 Agent 与多机协作实测

2026-12-21 · 本机 B 与 school C · 真实任务 3 个，另测 SDK 和追问

**两次多步任务均通过 MCP 从本机 dsh 向 school 上的编辑 Agent 传递了结构化数据。** 订单任务没有指定代理、步骤数量或工具名，中心仍拆出了先计算后写作的依赖。默认离线启动只注册了 Mock 和 CLI。真实双机测试使用临时配置，复现时需要重新接入模型。

[订单计划](natural.png) · [最终工作台](orders-end.png) · [资源页](servers.png) · [Agent 会话](editor.png) · [错误现场](error.png) · [复核脚本](verify.py)

## 1　用户从首页看到的流程

| 检查 | 实际结果 |
|---|---|
| 输入与规划 | 浏览器自动评估 3 次，真实规划模型返回两份二步 DAG 和一份单步计划。模型可见 node、name、kind、tags。资源页填写的能力描述没有送入规划请求，见 [网关记录](relay.json) |
| 用户确认 | 两份 DAG 均在确认前等待。单步通知自动开始，未要求确认。确认后重新选择执行端。另用本地测试验证待确认计划可取消 |
| 分工与依赖 | B 的 coder 是 dsh，C 的 editor 是 HTTP LLM。两份任务都在第一步结束后启动第二步。当前样本是串行依赖，未验证真实并行分支 |
| A2A | 中心通过 Router 创建 Session 并发送，Core 将消息封装为 A2A 请求，Daemon 领取和回报。另用官方 SDK 读取 Agent Card，经其声明的 JSON-RPC 地址调用 editor，返回 MOSAIC53，见 [SDK 回执](sdk.json) |
| MCP | 两次上游都是 dsh 实际调用 complete_step。L2 由测试控制器核对本次任务、步骤与执行者后自动批准，未实测人工点击审批。末端 editor 使用 kernel_fallback。HTTP 适配器没有 MCP 工具执行循环 |
| 会话与异常 | 首次 dsh 缺凭据，工作台收到告警。通过管理 API 修正后在中央输入“重试”，原 Run 完成。中心的普通追问与子会话上下文仍有问题 |
| 设备管理 | 双机资源、标签与会话可查，点会话回到所属任务。1280×720 临时三节点集群上，浏览器完成接入、修改、重启、移除，重启后选中项退回服务器，需要重新点 Agent。[操作记录](ui-log.json) |
| 回归 | [Python 251 项通过](reg.log)，[TypeScript 类型检查通过](ts.log)。实测已有 dist，1440×900 双机工作台、390×844 窄屏抽查。未把旧版浏览器测试计为新工作台测试 |

这里按任务依赖图 DAG 验证规划。没有发现中心在这条路径里执行知识库检索或 RAG。中心向上游下发任务时，消息 source 取另一名在线代理。收据样例第一步的 source 显示为 editor，发起者实际是中心，审计归因需改进。MCP 将结果写回中心，由中心组装下游输入。

![自然语言订单任务的模型规划](natural.png)

## 2　真实任务证据

- **订单日报**。用户只给出 128、45、128、−20 元，并说明两笔 128 是不同订单。模型把计算交给 coder，把撰稿交给 editor。MCP 数据包含净收入 281 元、退款 1 笔。远端返回“今日日报：净收入281元，退款1笔。”并另附字数备注。[确认前](orders-plan.json) · [完成后](saved-coord-b7dcb9815d.json) · [MCP 审批请求](approval-c-5f9ba87d42f1c31de50d1528514af8c3.json)
- **收据交接**。用户指定两名代理，要求上游算 37 × 19 − 8 并自行生成四位码。原始输入未包含 4827，交接摘要只写了算式，结构化字段写入 695 和 4827。下游模型请求和最终收据都有这两个值。[第一轮](coord-887034a67c.json) · [追问后](saved-coord-887034a67c.json) · [MCP 审批请求](approval-c-8fa9d3e3ae0354834f8b115601c1c994.json)
- **单步通知**。中心选中 editor，直接输出“仓库今晚八点关，请及时取件”。[单步记录](saved-coord-950e8e8bd1.json)
- **双机核对**。从 [school 数据库](remote.json) 取出 5 条完成记录，与 [Core 数据库](tasks.json) 逐条核对任务 ID、会话、目标实例、轮次和终态。包括收据、追问、通知、SDK、日报。school 无外网，临时 wheel 离线部署，模型连接通过 SSH 回到本机。远端负责执行 Agent 进程，推理由云端提供。本机持有真实密钥，远端只使用临时转发凭据。测试服务、隧道及本轮远端临时目录均已清理。

![两端交接与收据](receipt.png)

## 3　优先修复项

| 优先级 | 复现与影响 | 建议验收条件 |
|---|---|---|
| P0 | 默认运行 offline/workbench.sh，问 19 加 22，被派给 shell 并等待审批超时。订单任务交给 Mock，回显提示词后标完成。[默认入口记录](default.json) | 演示代理清晰标识，真实任务默认排除 Mock。自然语言不能直接转为 shell 命令。缺真实执行端时引导接入 |
| P0 | 模拟任务要求 1,000,000 MiB 内存和显存，所有返回候选 hw_ok 均为 false，仍由 Mock 执行并标完成。没有分配这些真实资源。[capacity](checks.json) | coordinator.py 的 place_step 先淘汰不符合硬条件的节点。没有候选时等待或明确失败。goals.py 的 admit_send 目前按 legacy.send 100m CPU、64 MiB 预留，应贯通步骤资源需求 |
| P0 | 故障 Agent 首次和直接追问均返回 LLM_UNREACHABLE。对同步接口发送空对象，系统合成“用户已确认步骤…完成”并运行下游。界面失败态也提供空参数同步入口。[sync_after_failure](checks.json) | 无成功回复或用户明确补交的内容时继续阻塞。人工跳过需独立确认并留痕 |
| P1 | 同一 session 第二轮询问上轮核验码，editor 回复“无上下文”。追问替换 step.task_id、output，原 handoff 保持不变。中心被问金额换算时只回状态。[追问](followup.png) | 给子代理传递经过筛选的会话历史，追问与原始交付分开保存。中心区分普通问答和控制指令。复测应答 4827 和 69500 分 |
| P1 | dsh 只配在 Daemon 环境仍收到 MISSING_CREDENTIALS。需在 Agent 规格 env_allowlist 显式列出 DEEPSEEK_API_KEY。资源页没有 dsh 白名单字段，run_demo 还会在启动各 Daemon 前移除密钥 | 增加受控的凭据引用和启动前可用性检查。禁止将密钥值写入前端或配置快照。显示真实模式与降级原因 |
| P1 | editor 的能力描述未进入规划输入。普通 HTTP 代理只发 system 与 user 文本，使用输出兜底。中心摘要混合中间结果与最终稿 | 规划包含经过筛选的描述与工具能力。区分明确 MCP 交接和文本兜底。最终稿可单独复制 |

本轮覆盖了同一任务失败后在中心重试、同一子会话追问与无结果同步。没有用真实模型验证成功的人工修复后再同步，也没有验证多轮并行调度收益。资源不足和空同步使用本机无计费注入。

## 4　实际用量

| 来源 | 计数口径 | 输入 token | 输出 token |
|---|---|---:|---:|
| 中心规划 | 3 次 deepseek-flash 请求 | 869 | 518 |
| school editor | 5 次 deepseek-flash 请求，含追问和 SDK | 932 | 49 |
| 本机 dsh | 2 个成功任务，按适配器汇总，含缓存读取 | 12509 | 696 |
| 合计 | 15573 token | 14310 | 1263 |

网关记录与任务回执中的 editor 用量只统计一次。dsh 可能有多轮内部调用，未按两个 HTTP 请求计数。没有账单金额。网关限制单次最大输出 800 tokens 并关闭思考，未改变业务代码。规划与 editor 均通过临时本机网关，默认模型选择未验证。

## 5　复核与复现

在证据目录内执行以下命令。校验记录中的失败现象属于复核通过，不代表产品缺陷已经修复。

~~~bash
sha256sum -c SHA256SUMS --quiet
python verify.py
~~~

在项目根目录运行以下非付费测试，需已有 Python 依赖和 Playwright 浏览器。若本机只有系统 Chromium，请先指定 CHROMIUM_PATH。输出写入新目录。probe.py 的不可达测试使用本机 127.0.0.1:1，资源不足仅声明需求。测试容器与服务均为临时进程。

~~~bash
dir=results/coordinator-20261221
export W=$(mktemp -d)
export PYTHONPATH="$PWD"
python "$dir/probe.py"
python "$dir/default.py"
node "$dir/resources.mjs"
~~~

[源码与构建产物摘要](sources.sha256) 以仓库根目录为基准。真实运行回执仅供离线复核，未打包真实密钥或自动重放付费请求。
