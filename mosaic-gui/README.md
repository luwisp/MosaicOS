# MosaicOS 工作台

从项目根目录运行 `bash offline/workbench.sh`。首页支持目标、授权附件、计划修订和任务详情。设备按物理主机展示，实验中心读取 `public/m9-archive.json`。旧会话、审批、触发器和记忆移入「系统管理」。运行 `npm run test:goals` 验证新页面，`npm run test:e2e` 验证兼容路径。两套测试使用本地临时集群，设置 `PYTHON` 和 `CHROMIUM_PATH` 指向已安装依赖的 Python 与 Chromium。详见 [M9–M11 记录](../docs/M9-M11/implementation.md)。

## 原控制台

运行项目根目录的 `uv run --locked python -m scripts.m4_demo`，在浏览器打开 B 节点地址。控制台由本机 Daemon 托管。仓库包含 `dist/`，演示时可以直接使用。

填入本次集群的访问令牌。需要审批、查看审计或控制进程时，再填入管理令牌。令牌存入当前标签页的 `sessionStorage`，退出登录时清除。请求通过同源的 `/v1/` 和 `/hub/v1/` 访问本机 Daemon 和 Core，事件流用带 Authorization 的 fetch 读取。

## 操作

- **集群监控**。选择拓扑中的节点筛选下方进程，点击 Agent 名称打开会话。CPU 显示进程累计用时，RSS 以 MiB 显示。重启和终止进程需再次确认。
- **会话控制台**。输入文本后按 Enter 发送，Shift + Enter 换行。CLI 使用完整 argv 数组，如 `["uname","-a"]`。在「任务参数」指定来源、超时、Mock 步数和转发目标。任务详情可复制任务 ID 和会话 ID。展开跨机调用链查看子任务。Core 恢复后，可在暂停任务上点击「恢复执行」。
- **审批中心**。管理用户会收到待审批抽屉。先核对来源、目标、完整参数和剩余时间，再批准或拒绝。审计记录可以切换本机和 Core。
- **状态与记忆**。共享状态按版本校验写入。发生冲突时可对照最新值保留草稿再编辑。离线时只显示本机 `local:` 空间。记忆按会话 ID、Agent 名称或 `global` 检索。创建触发器时选择已存在且仍有效的跨机会话。

## 开发与构建

使用 Node.js 22，在本目录运行下列命令。构建后重启 Daemon。

```bash
npm ci
npm run build
```

开发时可用 `MOSAIC_DAEMON_URL=http://127.0.0.1:8101 npm run dev` 启动前端，地址替换为本机 Daemon 实际地址。前端与后端运行时各自的凭据无需写入构建配置。

## 端到端回归

在完整仓库的 Linux 环境中执行。测试通过 Python 启动独立的 Core、三个 Daemon 和六个 Agent，使用随机端口与临时数据库。无需外部模型凭据或已运行的服务。浏览器使用 Playwright Chromium，也可将 `CHROMIUM_PATH` 指向现有兼容的 Chromium 可执行文件并跳过安装浏览器的命令。

```bash
cd /mnt/d/Code/MosaicOS
export UV_PROJECT_ENVIRONMENT="${XDG_CACHE_HOME:-$HOME/.cache}/mosaicos/venv"
uv sync --locked
cd mosaic-gui
npm ci
npm run build
npx --no-install playwright-core install --only-shell --no-remove chromium
PYTHON="$UV_PROJECT_ENVIRONMENT/bin/python" npm run test:e2e
```

回归覆盖角色权限、进程管理、ACP 流式任务、子任务折叠与取消、跨机和本机审批、CAS 冲突、两种记忆、触发器增删以及 320 和 390 像素宽度下的页面布局。故障用例在三步任务完成第二步后强制停止测试 Core，检查本机消息与共享状态，重启后通过控制台恢复任务，再查询后端确认本轮只执行第三步。
