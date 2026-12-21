import { useEffect, useMemo, useRef, useState } from 'react'
import { ArrowLeft, ArrowUp, CaretRight, SidebarSimple, TreeStructure } from '@phosphor-icons/react'
import { clock, dateTime, errorText, type Client } from './api'
import {
  coordinator,
  type CoordinatorRun,
  type CoordinatorStep,
  type Mode,
  type RunSummary,
  type SubMessage,
} from './coordinatorApi'
import { go } from './runs'
import { Markdown, SmartContent } from './Markdown'

const statuses = {
  awaiting_confirm: '待确认',
  running: '运行中',
  needs_attention: '需处理',
  completed: '已完成',
  failed: '失败',
  canceled: '已取消',
  pending: '等待中',
  waiting_approval: '待审批',
}
const sources = { mcp: 'MCP 交接', kernel_fallback: '内核兜底', user_sync: '人工同步' }
const roles = {
  user: '我',
  coordinator: '中央协调器',
  system: '系统',
  alert: '告警',
  agent: '子代理',
  tool: '工具',
}
const modeName = (mode: Mode) => (mode === 'fast' ? 'Fast Path' : 'DAG 规划')
function Status({ value }: { value: keyof typeof statuses }) {
  return (
    <span className="co-tag" data-state={value}>
      {statuses[value]}
    </span>
  )
}

function Composer({
  busy,
  send,
  landing = false,
  direct = false,
}: {
  busy: boolean
  send: (text: string, mode?: Mode) => Promise<boolean>
  landing?: boolean
  direct?: boolean
}) {
  const [text, setText] = useState('')
  const [mode, setMode] = useState<Mode | ''>('')
  const offline = new URLSearchParams(location.search).get('demo') === 'offline'
  const placeholder = landing
    ? '描述任务、输入条件和期望结果…'
    : direct
      ? '直接向子代理发送消息…'
      : '向中央协调器补充要求…'
  return (
    <form
      className={'co-compose ' + (landing ? 'co-start' : '')}
      onSubmit={async (e) => {
        e.preventDefault()
        if (!busy && text.trim() && (await send(text.trim(), mode || undefined))) setText('')
      }}
    >
      {landing && (
        <button
          type="button"
          className="co-sample-btn"
          disabled={busy}
          onClick={() =>
            setText(
              offline
                ? '请完成上线前综合检查：并行核算订单、分析接口日志、验证可用率公式，然后汇总上线报告。'
                : '请先让 dsh-qwen 核算订单金额 128、45、128、-20 元的净收入和退款笔数，写入 orders.txt 并读回后通过 MCP 交接。再让 opencode-qwen 根据上游结果写一条 35 字内的中文日报，保存为 daily.txt、读回并交付。',
            )
          }
        >
          {offline ? '示例：上线前综合检查（离线）' : '示例：订单核算与日报'}
        </button>
      )}
      <textarea
        aria-label={placeholder}
        placeholder={placeholder}
        rows={landing ? 4 : 2}
        value={text}
        maxLength={32768}
        readOnly={busy}
        onChange={(e) => setText(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === 'Enter' && (e.ctrlKey || e.metaKey) && !e.nativeEvent.isComposing)
            e.currentTarget.form?.requestSubmit()
        }}
      />
      <div className="co-line">
        {landing ? (
          <select aria-label="调度模式" value={mode} onChange={(e) => setMode(e.target.value as Mode | '')}>
            <option value="">自动评估</option>
            <option value="fast">单机快路径</option>
            <option value="plan">多步规划 DAG</option>
          </select>
        ) : (
          <small>Ctrl / ⌘ + Enter</small>
        )}
        <button className="primary" disabled={busy || !text.trim()}>
          {landing ? '提交任务' : '发送'}
          <ArrowUp />
        </button>
      </div>
    </form>
  )
}

function Landing({ client }: { client: Client }) {
  const api = useMemo(() => coordinator(client), [client])
  const [cluster, setCluster] = useState<Awaited<ReturnType<typeof api.resources>>>()
  const [runs, setRuns] = useState<RunSummary[]>()
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const mounted = useRef(false)
  useEffect(() => {
    mounted.current = true
    const refresh = () => api.resources().then(setCluster).catch(e => setError(errorText(e)))
    void refresh()
    const timer = window.setInterval(refresh, 10000)
    api
      .list()
      .then((data) => setRuns(data.runs))
      .catch((e) => setError(errorText(e)))
    return () => {
      window.clearInterval(timer)
      mounted.current = false
    }
  }, [api])
  return (
    <div className="co co-home">
      <h1>任务工作台</h1>
      {cluster && (
        <div className="co-meta-bar">
          <span className="co-tag">
            {cluster.planner_model
              ? (cluster.planner_harness ? cluster.planner_harness + ' · ' : '') + cluster.planner_model
              : '规则规划'}
          </span>
          <span className="co-tag" data-state={cluster.agent_models > 0 ? 'completed' : 'needs_attention'}>
            {cluster.agent_models} 个可用代理
          </span>
        </div>
      )}
      {cluster?.agent_models === 0 && <p role="alert">当前没有可用代理。</p>}
      <Composer
        landing
        busy={busy || cluster?.agent_models === 0}
        send={async (text, mode) => {
          setBusy(true)
          try {
            const run = await api.create(text, mode)
            if (mounted.current) go('workbench/' + run.run_id)
            return true
          } catch (e) {
            setError(errorText(e))
            return false
          } finally {
            setBusy(false)
          }
        }}
      />
      {error && <p role="alert">{error}</p>}
      <h2>最近任务</h2>
      {!runs && !error && <p>加载中…</p>}
      {runs?.length === 0 && <p>暂无任务</p>}
      {runs?.map((r) => (
        <button className="co-item" key={r.run_id} onClick={() => go('workbench/' + r.run_id)}>
          <span className="co-line">
            <strong className="co-truncate">{r.prompt}</strong>
            <Status value={r.status} />
            <CaretRight />
          </span>
          <small>
            {modeName(r.mode)} · {r.completed_steps}/{r.step_count} 步 · {dateTime(r.updated_at)}
          </small>
        </button>
      ))}
    </div>
  )
}

function Timeline({ messages }: { messages: SubMessage[] }) {
  return (
    <div role="log">
      {messages.map((m) => (
        <div key={m.id} className="co-msg" data-role={m.role}>
          <h4>
            {roles[m.role]} <time>{clock(m.created_at)}</time>
          </h4>
          {m.role === 'user' ? (
            <div className="co-text">{m.content}</div>
          ) : (
            <SmartContent content={m.content} />
          )}
        </div>
      ))}
    </div>
  )
}

function StepRow({ step: s, detail, open }: { step: CoordinatorStep; detail?: boolean; open: () => void }) {
  const r = s.resources
  return (
    <button className="co-item" onClick={open}>
      <span className="co-line">
        <code>{s.step_id}</code>
        <strong>{s.title}</strong>
        <Status value={s.status} />
        <CaretRight />
      </span>
      {detail && (
        <>
          {s.depends_on.length > 0 && (
            <span className="co-wrap">
              {s.depends_on.map((d) => (
                <span key={d} className="co-tag">
                  {d}
                </span>
              ))}{' '}
              → {s.step_id}
            </span>
          )}
          <span className="co-text">{s.instruction}</span>
          <span className="co-wrap">
            {s.required_capabilities.map((c) => (
              <span className="co-tag" key={c}>
                {c}
              </span>
            ))}
            <small>
              {s.weight} · CPU {r.cpu_m}m / RAM {r.mem_mib} MiB / GPU {r.gpu_mib} MiB
            </small>
          </span>
        </>
      )}
      <span className="co-wrap">
        <span className="co-tag">
          {s.assigned_node || '待分配'} / {s.assigned_agent_name || s.assigned_agent || '待分配'}
        </span>
        {s.handoff && <span className="co-tag">{sources[s.handoff.source]}</span>}
      </span>
      {detail && s.lease && <small>租约 {s.lease.lease_id.slice(0,8)} · {s.lease.host_id} · 排队 {Math.round(s.lease.wait_ms)} ms · 有效优先级 {s.lease.effective}</small>}
      {detail && s.placement_reason && <small>{s.placement_reason}</small>}
    </button>
  )
}

function Active({ client, runId }: { client: Client; runId: string }) {
  const api = useMemo(() => coordinator(client, runId), [client, runId])
  const [run, setRun] = useState<CoordinatorRun>()
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [loadError, setLoadError] = useState('')
  const [open, setOpen] = useState(false)
  const [selected, select] = useState('')
  const version = useRef(0)
  const status = run?.status
  const polling = status === 'running' || status === 'needs_attention'
  useEffect(() => {
    if (polling || status === 'completed') setOpen(true)
  }, [polling, status])
  useEffect(() => {
    if (busy || (status && !polling)) return
    let disposed = false
    let timer: number
    const start = version.current
    async function read() {
      try {
        const data = await api.get()
        if (!disposed && start === version.current) {
          setRun(data)
          setLoadError('')
        }
      } catch (e) {
        if (!disposed && start === version.current) setLoadError(errorText(e))
      } finally {
        if (!disposed && start === version.current) timer = window.setTimeout(read, 2000)
      }
    }
    if (!status) void read()
    else timer = window.setTimeout(read, 2000)
    return () => {
      disposed = true
      clearTimeout(timer)
    }
  }, [api, busy, status, polling])
  async function act(request: () => Promise<CoordinatorRun>) {
    version.current++
    setBusy(true)
    setError('')
    try {
      setRun(await request())
      setLoadError('')
      return true
    } catch (e) {
      setError(errorText(e))
      return false
    } finally {
      setBusy(false)
    }
  }
  const step = run?.steps.find((s) => s.step_id === selected)

  const back = (
    <button onClick={() => go('workbench')}>
      <ArrowLeft />
      工作台
    </button>
  )
  if (!run)
    return (
      <div className="co">
        {back}
        <p role="status">{loadError || '加载任务中…'}</p>
      </div>
    )
  const rows = (detail: boolean) =>
    run.steps.map((s) => (
      <StepRow
        key={s.step_id}
        step={s}
        detail={detail}
        open={() => {
          select(s.step_id)
          setOpen(true)
        }}
      />
    ))
  return (
    <div className="co">
      <div className="co-wrap co-toolbar">
        {back}
        <span className="co-tag">{modeName(run.mode)}</span>
        <span className="co-tag">{run.planner === "model" ? "模型规划" : "规则规划"}</span>
        <Status value={run.status} />
        <button className="outline" aria-expanded={open} onClick={() => setOpen(!open)}>
          <SidebarSimple />
          子会话 · {run.steps.length}
        </button>
      </div>
      {(error || loadError) && <p role="alert">{error || loadError}</p>}
      <div className={'co-layout ' + (open ? 'co-split' : '')}>
        <div className="co-pane">
          <div className="co-scroll">
            {!run.messages.some((m) => m.role === 'user') && <h2>{run.prompt}</h2>}
            <Timeline messages={run.messages} />
            {run.analysis && !run.messages.some((m) => m.content === run.analysis) && (
              <Markdown text={run.analysis} />
            )}
            <div className="co-plan">
              <h2>
                <TreeStructure />
                {run.mode === 'plan' ? 'DAG 计划与调度' : '单机调度'}
              </h2>
              {rows(true)}
              {status === 'awaiting_confirm' && (
                <div className="co-wrap co-confirm">
                  <button className="primary" disabled={busy} onClick={() => act(() => api.confirm())}>
                    确认并启动调度
                  </button>
                  <button className="outline" disabled={busy} onClick={() => act(api.cancel)}>
                    取消
                  </button>
                </div>
              )}
            </div>
          </div>
          <Composer busy={busy} send={(text) => act(() => api.message(text))} />
        </div>
        {open && (
          <div className="co-pane co-side">
            {step ? (
              <>
                <button className="co-return" onClick={() => select('')}>
                  <ArrowLeft />
                  运行中子会话
                </button>
                <div className="co-scroll" key={"log-" + step.step_id}>
                  <h2>
                    子会话内容 <Status value={step.status} />
                  </h2>
                  <p>
                    {step.title} · {step.assigned_agent_name || step.assigned_agent}
                  </p>
                  <Timeline messages={step.sub_messages} />
                  {step.output && (
                    <>
                      <h4>实时输出</h4>
                      <SmartContent content={step.output} />
                    </>
                  )}
                  {step.error && <p role="alert">{step.error}</p>}
                  {step.handoff && (
                    <div className="co-handoff">
                      <span className="co-tag">{sources[step.handoff.source]}</span>
                      <SmartContent content={step.handoff.summary} compact />
                    </div>
                  )}
                  {status !== 'canceled' && step.status === 'failed' && step.correction && (
                    <button
                      className="outline"
                      disabled={busy}
                      onClick={() => act(() => api.resume(step.step_id))}
                    >
                      同步结果并继续下游
                    </button>
                  )}
                </div>
                <Composer
                  key={step.step_id}
                  busy={busy || !['failed','completed'].includes(step.status) || status === 'canceled'}
                  direct
                  send={(text) => act(() => api.direct(step.step_id, text))}
                />
              </>
            ) : (
              <div className="co-scroll">
                <h2>运行中子会话</h2>
                {rows(false)}
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  )
}

export function Workbench({ client, runId }: { client: Client; runId?: string }) {
  return runId ? <Active client={client} runId={runId} /> : <Landing client={client} />
}
