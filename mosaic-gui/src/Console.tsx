import { useEffect, useRef, useState } from 'react'
import {
  ArrowRight,
  ChatTeardropText,
  ClockCounterClockwise,
  PaperPlaneTilt,
  Play,
  SlidersHorizontal,
  Stop,
} from '@phosphor-icons/react'
import { AgentMark } from './ClusterTop'
import { type Agent, type Task, clock, dateTime, homeNode, id, shortUri, terminal } from './api'
import type { Cluster } from './cluster'
import { CopyId, Empty, ErrorLine, Priority, State, useAction } from './ui'
import { DataView, formatCommand } from './StructuredData'
import { SmartContent } from './Markdown'

type Prompts = Record<string, { task: Task; text: string }>
type TaskProps = { cluster: Cluster; task: Task; tasks: Task[]; prompts: Prompts }
const parentOf = (task: Task) => task.parent_id ?? task.origin_task_id

function TaskView({ cluster, task, tasks, prompts }: TaskProps) {
  const { client, live, refresh, setDrawer } = cluster
  const tid = task.task_id
  const current = live[tid]
  const action = useAction()
  const children = tasks.filter((other) => parentOf(other) === tid && other !== task)
  const prompt =
    prompts[tid]?.text ||
    task.payload?.text ||
    (Array.isArray(task.payload?.argv) ? '$ ' + formatCommand(task.payload.argv as string[]) : undefined)
  const output = task.result?.text || task.result?.stdout || current?.stdout
  const isTerminalOutput = Boolean(task.result?.stdout && !task.result?.text)
  const stderr = task.result?.stderr || current?.stderr
  const errorMessage = !task.error
    ? ''
    : typeof task.error === 'string'
      ? task.error
      : [
          (task.error as { code?: string; message?: string }).code,
          (task.error as { code?: string; message?: string }).message,
        ]
          .filter(Boolean)
          .join(' · ') || JSON.stringify(task.error)
  const step = Math.max(task.last_step ?? 0, current?.step ?? 0)
  const paused = task.state === 'paused'
  const awaiting = task.state === 'input-required' || cluster.approvals.some((req) => req.task_id === tid)
  function update() {
    void action.run(async () => {
      if (paused) await client.request('tasks/' + id(tid) + '/resume', { body: {} })
      else await client.acp('cancel', { sessionId: task.target, _meta: { taskId: tid } })
      refresh()
    })
  }
  return (
    <article className="task" data-task={tid}>
      <div className="row spread task-heading">
        <div className="row">
          <strong title={task.source}>{shortUri(task.source)}</strong>
          <ArrowRight />
          <strong title={task.target}>{shortUri(task.target)}</strong>
        </div>
        <div className="row">
          <time title={dateTime(task.started_at)}>{clock(task.started_at)}</time>
          <State state={task.state} />
        </div>
      </div>
      {prompt && <div className="prompt">{prompt}</div>}
      {(task.steps || step > 0) && (
        <div className="progress row">
          <span>
            Checkpoint · {step}
            {task.steps ? ' / ' + task.steps : ''}
          </span>
          {task.steps && <progress aria-label="断点进度" value={step} max={task.steps} />}
        </div>
      )}
      {task.result?.resumed_from != null && (
        <small>
          已从第 {task.result.resumed_from} 步恢复 · 本轮执行步骤 {task.result.executed_steps?.join('、') || '无'}
        </small>
      )}
      {current?.calls?.map((call, i) => (
        <details className="detail" key={i}>
          <summary>工具调用 · {call.tool || call.type}</summary>
          <DataView data={call} compact allowRaw />
        </details>
      ))}
      {output && (isTerminalOutput ? <pre className="output">{output}</pre> : <div className="output"><SmartContent content={output} /></div>)}
      {stderr && <pre className="output red">{stderr}</pre>}
      {task.result?.truncated && <small>输出已截断</small>}
      {errorMessage && <ErrorLine text={errorMessage} />}
      {task.state === 'working' && !output && !awaiting && (
        <div className="row muted">
          <i className="pulse" />
          正在执行…
        </div>
      )}
      <div className="row spread task-footer">
        <details className="detail">
          <summary>任务详情 · {tid.slice(0, 10)}</summary>
          <div className="row wrap">
            <CopyId value={tid} label="任务 ID" />
            <CopyId value={task.session_id} label="会话 ID" />
          </div>
          <DataView data={task} compact allowRaw />
        </details>
        {!terminal(task) && (
          <div className="row">
            {awaiting && (
              <button className="outline" onClick={() => setDrawer(true)}>
                查看审批
              </button>
            )}
            <button className={paused ? 'primary' : 'outline'} disabled={action.busy} onClick={update}>
              {paused ? (
                <>
                  <Play />
                  恢复执行
                </>
              ) : (
                <>
                  <Stop />
                  取消任务
                </>
              )}
            </button>
          </div>
        )}
      </div>
      <ErrorLine text={action.error} />
      {children.length > 0 && (
        <details className="chain" open>
          <summary>跨机调用链 · {children.length} 个子任务</summary>
          {children.map((child) => (
            <TaskView key={child.task_id} cluster={cluster} task={child} tasks={tasks} prompts={prompts} />
          ))}
        </details>
      )}
    </article>
  )
}

function Composer({
  agent,
  cluster,
  sent,
}: {
  agent: Agent
  cluster: Cluster
  sent: (task: Task, text: string) => void
}) {
  const { local, client, nodes } = cluster
  const [show, setShow] = useState(false)
  const [text, setText] = useState('')
  const [source, setSource] = useState('')
  const [priority, setPriority] = useState(1)
  const [timeout, setTimeoutSeconds] = useState(60)
  const [steps, setSteps] = useState(1)
  const [delay, setDelay] = useState(0)
  const [forward, setForward] = useState('')
  const action = useAction()
  const cli = agent.kind === 'cli'
  const mock = agent.kind === 'mock'
  const targetOnline = nodes.some((node) => node.online && node.node === homeNode(agent.uri))
  const available = nodes.some(
    (node) => node.online && node.agents.some((a) => a.uri === agent.uri && a.state === 'RUNNING'),
  )
  const form = useRef<HTMLFormElement>(null)
  function send() {
    void action.run(async () => {
      const message = text.trim()
      const extras = { priority, timeout_ms: timeout * 1000, source: source || undefined }
      let payload
      if (cli) {
        const argv = JSON.parse(message)
        if (!Array.isArray(argv) || !argv.length || argv.some((arg) => typeof arg !== 'string') || !argv[0]) {
          throw new Error('argv 应为非空字符串数组，例如 ["uname","-a"]')
        }
        payload = { argv }
      } else if (mock) {
        payload = {
          text: message,
          steps: steps > 1 ? steps : undefined,
          delay_ms: delay,
          forward: forward ? [forward] : [],
        }
      }
      const { taskId, contextId } = await client.acp<{ taskId: string; contextId: string }>('prompt', {
        sessionId: agent.uri,
        prompt: [{ type: 'text', text: message }],
        _meta: { ...extras, payload },
      })
      const now = Date.now() / 1000
      sent(
        {
          task_id: taskId,
          session_id: contextId,
          state: 'working',
          target: agent.uri,
          source: source || local.node,
          enqueued_at: now,
          started_at: now,
          steps: mock && steps > 1 ? steps : undefined,
        },
        message,
      )
      setText('')
    })
  }
  return (
    <form
      className="composer"
      ref={form}
      onSubmit={(event) => {
        event.preventDefault()
        send()
      }}
    >
      {show && (
        <div className="options row wrap">
          <label>
            调用来源
            <select value={source} onChange={(e) => setSource(e.target.value)}>
              <option value="">本机默认</option>
              {local.agents.map((a) => (
                <option key={a.uri} value={a.uri}>
                  {a.name}
                </option>
              ))}
            </select>
          </label>
          <label>
            超时（秒）
            <input
              min="1"
              max="600"
              type="number"
              required
              value={timeout}
              onChange={(e) => setTimeoutSeconds(+e.target.value)}
            />
          </label>
          {mock && (
            <>
              <label>
                步骤数
                <input
                  type="number"
                  min="1"
                  max="1000"
                  required
                  value={steps}
                  onChange={(e) => setSteps(+e.target.value)}
                />
              </label>
              <label>
                每步延迟（ms）
                <input
                  type="number"
                  min="0"
                  max="300000"
                  required
                  value={delay}
                  onChange={(e) => setDelay(+e.target.value)}
                />
              </label>
              <label>
                转发到
                <select value={forward} onChange={(e) => setForward(e.target.value)}>
                  <option value="">不转发</option>
                  {nodes
                    .filter((n) => n.online && (homeNode(agent.uri) !== local.node || n.node === local.node))
                    .flatMap((n) =>
                      n.agents
                        .filter((a) => a.kind === 'mock' && a.uri !== agent.uri)
                        .map((a) => (
                          <option value={a.uri} key={a.uri}>
                            {shortUri(a.uri)}
                          </option>
                        )),
                    )}
                </select>
              </label>
            </>
          )}
        </div>
      )}
      <ErrorLine text={action.error} />
      <textarea
        rows={2}
        required
        maxLength={cli ? 262144 : 16384}
        value={text}
        disabled={!available || action.busy}
        aria-label={cli ? 'CLI 参数' : '会话消息'}
        placeholder={
          !targetOnline
            ? '节点已离线'
            : !available
              ? '当前 Agent 不可用'
              : cli
                ? '输入 argv 数组，例如 ["uname", "-a"]'
                : '输入消息，Enter 发送，Shift + Enter 换行'
        }
        onChange={(e) => setText(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Enter' && !e.shiftKey && !e.nativeEvent.isComposing) {
            e.preventDefault()
            if (available && !action.busy && text.trim()) form.current?.requestSubmit()
          }
        }}
      />
      <div className="row spread">
        <div className="row">
          <button className="outline" type="button" aria-expanded={show} onClick={() => setShow(!show)}>
            <SlidersHorizontal />
            任务参数
          </button>
          <Priority value={priority} change={setPriority} />
          {mock && steps > 1 && <em>{steps} 步</em>}
        </div>
        <button className="primary" type="submit" disabled={!text.trim() || !available || action.busy}>
          <PaperPlaneTilt />
          发送
        </button>
      </div>
    </form>
  )
}

export function Console({
  cluster,
  selected,
  choose,
}: {
  cluster: Cluster
  selected: string
  choose: (value: string) => void
}) {
  const { nodes, sessions, tasks, live } = cluster
  const { prompts, setPrompts } = cluster
  const [history, setHistory] = useState(false)
  const [filter, setFilter] = useState('')
  const sidebar = useRef<HTMLElement>(null)
  const list = useRef<HTMLDivElement>(null)
  const nearEnd = useRef(true)
  const agents = nodes.flatMap((node) => node.agents)
  const choices = [...agents, ...sessions.filter((session) => !agents.some((a) => a.uri === session.uri))]
  const current = choices.find((agent) => shortUri(agent.uri) === shortUri(selected)) || choices[0]
  const optimistic = Object.values(prompts)
    .map((prompt) => prompt.task)
    .filter((row) => !tasks.some((t) => t.task_id === row.task_id) && Date.now() / 1000 - row.started_at! < 15)
  const all = [...optimistic, ...tasks]
  const rows = all.filter((task) =>
    history
      ? [task.task_id, task.session_id, task.source, task.target, task.state].some((value) =>
          value?.toLowerCase().includes(filter.toLowerCase()),
        )
      : shortUri(task.target) === shortUri(current?.uri),
  )
  const roots = rows.filter((row) => !rows.some((parent) => parent.task_id === parentOf(row))).reverse()
  const uri = current?.uri
  useEffect(() => {
    nearEnd.current = true
    sidebar.current
      ?.querySelector('button[aria-pressed="true"]')
      ?.scrollIntoView({ block: 'nearest', inline: 'nearest' })
  }, [uri, history])
  useEffect(() => {
    if (nearEnd.current && list.current) list.current.scrollTop = list.current.scrollHeight
  }, [live, tasks, uri, history, prompts, filter])

  return (
    <main className="page console-page">
      <section className="panel workspace">
        <aside ref={sidebar}>
          <h2>会话控制台</h2>
          <button className="history" aria-pressed={history} onClick={() => setHistory(true)}>
            <ClockCounterClockwise />
            全部任务 <em>{all.length}</em>
          </button>
          {nodes.map((node) => (
            <div className="group" key={node.node}>
              <h4>
                <i className={node.online ? 'online' : ''} />
                {node.node}
              </h4>
              {choices
                .filter((agent) => homeNode(agent.uri) === node.node)
                .map((agent) => (
                  <button
                    key={agent.uri}
                    aria-pressed={!history && agent.uri === uri}
                    title={agent.uri}
                    onClick={() => {
                      choose(agent.uri)
                      setHistory(false)
                    }}
                  >
                    <AgentMark kind={agent.kind} />
                    <strong className="ellipsis">{agent.name}</strong>
                    <small>{agent.kind}</small>
                  </button>
                ))}
            </div>
          ))}
        </aside>
        <div className="conversation">
          <header className="row spread">
            {history ? (
              <>
                <h2>全部任务</h2>
                <input
                  type="search"
                  placeholder="查找任务、会话或状态"
                  value={filter}
                  aria-label="查找任务"
                  onChange={(e) => setFilter(e.target.value)}
                />
              </>
            ) : (
              current && (
                <>
                  <h2 className="row">
                    <AgentMark kind={current.kind} />
                    {shortUri(uri)}
                  </h2>
                  <State state={nodes.some((n) => n.online && n.node === homeNode(uri)) ? current.state : 'OFFLINE'} />
                </>
              )
            )}
          </header>
          <div
            className="messages"
            ref={list}
            onScroll={(e) => {
              const el = e.currentTarget
              nearEnd.current = el.scrollHeight - el.clientHeight - el.scrollTop < 70
            }}
          >
            {!rows.length && (
              <Empty>
                {history ? (
                  '暂无匹配的任务'
                ) : current ? (
                  <>
                    <ChatTeardropText />向 {current.name} 发送第一条消息
                  </>
                ) : (
                  '暂无可用 Agent'
                )}
              </Empty>
            )}
            {roots.map((task) => (
              <TaskView key={task.task_id} {...{ cluster, task, prompts }} tasks={all} />
            ))}
          </div>
          {!history && current && (
            <Composer
              key={uri}
              cluster={cluster}
              agent={current}
              sent={(task, text) => {
                nearEnd.current = true
                setPrompts((previous) => ({
                  ...Object.fromEntries(Object.entries(previous).slice(-199)),
                  [task.task_id]: { task, text },
                }))
                cluster.refresh()
              }}
            />
          )}
        </div>
      </section>
    </main>
  )
}
