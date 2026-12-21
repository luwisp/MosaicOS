# MosaicOS

MosaicOS 是一个多节点 Agent 工作台。Core 管理任务依赖与资源调度，Daemon 管理节点上的 Agent 和会话。跨节点派发使用 A2A，Agent 通过 MCP 工具提交交接结果。

## 不用模型 API 的演示

准备 Linux x86-64、CPython 3.13，以及 `uv` 或带 pip 的 Python。前端构建产物和 Python 依赖包已随项目提供。

```bash
bash offline/demo.sh
```

打开终端打印的本机地址（包含 `?demo=offline`），在登录页分别填入终端显示的 `MOSAIC_TOKEN` 和 `MOSAIC_ADMIN_TOKEN`。

1. 在「任务工作台」点击「示例：上线前综合检查（离线）」，再点击「提交任务」。
2. 查看中心协调器拆出的四个步骤，在 DAG 计划中点击「确认并启动调度」。
3. 打开右侧子会话，看订单、日志、可用率三个步骤的执行节点和输出。三项完成后，汇总步骤读取交接内容并生成上线检查报告。

演示使用三个本地逻辑节点、固定样例和规则规划。步骤通过内核汇交结果，界面标记为「内核兜底」。运行 `bash offline/demo.sh --check` 可自检规划、派发、子会话和汇总。演示结束后按 Ctrl+C 关闭。

## 真实 Harness

复制 `.env.local.example` 为 `.env.local`，填写 SSH 别名、远端运行时路径和凭据文件位置，再运行 `bash offline/live.sh`。真实模型调用会计费。`.env.local` 由 Git 忽略，凭据可保存在项目外。

`mosaic/` 是内核和运行时，`mosaic-gui/` 是工作台，`scripts/` 是启动及实验入口，`tests/` 是测试，`artifacts_bench/` 保存答辩用的编程基准记录。

开发测试使用 `uv sync --locked` 和 `uv run pytest`。修改前端后在 `mosaic-gui/` 运行 `npm ci && npm run build`。
