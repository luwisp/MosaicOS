import { useState } from 'react'
import { ArrowLeft, ArrowsClockwise, Cpu } from '@phosphor-icons/react'
import type { Cluster } from './cluster'
import { clock, dateTime } from './api'
import { Empty, ErrorLine, CopyId } from './ui'
import { DataView } from './StructuredData'
import { duration, go, runLink, type Run, useResource } from './runs'

interface Item {
  task_id: string
  session_id: string
  initial_priority: number
  usage_ms: number
  penalty: number
  band: number
  age_boost: number
  effective_priority: number
  queue_seq: number
  slot?: number
  enqueued_at: number
  dispatched_at?: number
  ended_at?: number
  release_reason?: string
}
interface Snapshot {
  nodes: Record<
    string,
    {
      policy: string
      max_inflight: number
      inflight: number
      queued: number
      control: number
      aging_s: number
      threshold_s: number
      usage_ms: Record<string, number>
      waiting: Item[]
      running: Item[]
      recent: Item[]
    }
  >
}

export function DispatchTimeline({ cluster, params }: { cluster: Cluster; params: URLSearchParams }) {
  const { linked, client } = cluster
  const snap = useResource<Snapshot>(client, 'scheduler/snapshot', 1200, linked)
  const history = useResource<Run[]>(client, 'runs', 3500, linked)
  const [node, setNode] = useState('')
  const [run, setRun] = useState(params.get('run') || '')
  const [task, setTask] = useState(params.get('task') || '')
  const [since, offset] = useState(0)
  const [status, setStatus] = useState('')
  const nodes = Object.entries(snap.data?.nodes || {})
  const jobs = (history.data || []).flatMap((r) => r.steps?.map((s) => ({ run: r, step: s })) || [])
  const byTask = new Map(jobs.map((j) => [j.step.task_id, j]))
  const rows = nodes
    .flatMap(([n, q]) =>
      (['waiting', 'running', 'recent'] as const).flatMap((k) =>
        q[k].map((item) => ({
          ...item,
          node: n,
          type: k,
          job: byTask.get(item.task_id),
          policy: q.policy,
        })),
      ),
    )
    .filter(
      (r) =>
        (!node || node === r.node) &&
        (!status || status === r.type) &&
        (!run || run === r.job?.run.run_id) &&
        (!since || (r.ended_at || snap.timestamp) >= snap.timestamp - since) &&
        [r.task_id, r.session_id, r.job?.step.step_id].some((v) =>
          v?.toLowerCase().includes(task.toLowerCase().trim()),
        ),
    )
  const clear = () => {
    setNode('')
    setTask('')
    setRun('')
    offset(0)
    setStatus('')
  }
  return (
    <main className="page stack run-page">
      <div className="row spread wrap">
        <h1>调度与派发</h1>
        <div className="row wrap">
          {run && (
            <button className="text" onClick={() => go(runLink(run))}>
              <ArrowLeft />
              返回任务
            </button>
          )}
          <small>{snap.timestamp ? (linked ? '更新于 ' : '缓存于 ') + dateTime(snap.timestamp) : '等待读取'}</small>
          <button aria-label="刷新队列" className="icon" disabled={!linked} onClick={snap.refresh}>
            <ArrowsClockwise />
          </button>
        </div>
      </div>
      <ErrorLine text={snap.error || history.error} />
      <div className="dispatch-nodes">
        {nodes.map(([n, q]) => (
          <button key={n} className="panel" aria-pressed={node === n} onClick={() => setNode(node === n ? '' : n)}>
            <span className="row spread">
              <Cpu />
              <strong>{n}</strong>
              <em>{q.policy.toUpperCase()}</em>
              <span className="push">
                {q.inflight} / {q.max_inflight} 在途
              </span>
            </span>
            <span className="row slots">
              {Array.from({ length: Math.min(q.max_inflight, 48) }, (_, i) => (
                <i key={i} className={q.running.some((r) => r.slot === i + 1) ? 'taken' : ''} />
              ))}
            </span>
            <span className="row spread wrap">
              <small>待执行 {q.queued}</small>
              <small>控制 {q.control}</small>
              <small>历史会话 {Object.keys(q.usage_ms).length}</small>
            </span>
          </button>
        ))}
      </div>
      {nodes.length === 0 && <Empty>暂无派发队列</Empty>}
      <div className="row spread wrap run-tools">
        <h2>
          派发记录 <em>{rows.length}</em>
        </h2>
        <div className="row wrap">
          <select
            value={run}
            aria-label="筛选任务"
            onChange={(e) => {
              setRun(e.target.value)
              setTask('')
            }}
          >
            <option value="">全部任务</option>
            {(history.data || []).map((r) => (
              <option value={r.run_id} key={r.run_id}>
                {r.goal.slice(0, 16)} · {r.run_id.slice(-6)}
              </option>
            ))}
          </select>
          <select value={status} aria-label="筛选队列" onChange={(e) => setStatus(e.target.value)}>
            <option value="">全部队列</option>
            <option value="waiting">排队中</option>
            <option value="running">执行中</option>
            <option value="recent">已释放</option>
          </select>
          <select value={since} aria-label="时间范围" onChange={(e) => offset(+e.target.value)}>
            <option value={0}>快照全部</option>
            <option value={60}>近 1 分钟</option>
            <option value={300}>近 5 分钟</option>
          </select>
          <input
            type="search"
            value={task}
            aria-label="搜索步骤"
            placeholder="步骤、任务或会话 ID"
            onChange={(e) => setTask(e.target.value)}
          />
          <button className="text" onClick={clear}>
            清除筛选
          </button>
        </div>
      </div>
      <div className="panel dispatch-list">
        {rows.length > 0 ? (
          <table>
            <thead>
              <tr>
                <th>入队</th>
                <th>节点 · 槽位</th>
                <th>步骤 / 任务</th>
                <th>状态</th>
                <th>初始 → 入队 → 有效</th>
                <th>会话累计</th>
                <th>排队</th>
                <th>反馈 / 老化</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <tr key={r.node + '-' + r.queue_seq}>
                  <td>
                    <time>{clock(r.enqueued_at)}</time>
                  </td>
                  <td>
                    {r.node} · {r.slot ?? '—'}
                  </td>
                  <td>
                    {r.job && (
                      <button className="text" onClick={() => go(runLink(r.job!.run.run_id))}>
                        {r.job.step.step_id}
                      </button>
                    )}
                    <details>
                      <summary>{r.task_id.slice(0, 12)}…</summary>
                      <CopyId value={r.session_id} />
                      <DataView data={{ ...r, job: undefined }} compact allowRaw />
                    </details>
                  </td>
                  <td>
                    {r.type === 'waiting' ? '排队中' : r.type === 'running' ? '执行中' : r.release_reason || '已释放'}
                  </td>
                  <td className="mono">
                    {r.policy === 'fifo' ? 'FIFO' : `P${r.initial_priority} → P${r.band} → P${r.effective_priority}`}
                  </td>
                  <td>{duration(r.usage_ms / 1000)}</td>
                  <td>{r.dispatched_at ? duration(r.dispatched_at - r.enqueued_at) : '未派发'}</td>
                  <td>
                    {r.policy === 'mlfq' ? '降 ' + Math.max(0, r.band - r.initial_priority) : '—'} /{' '}
                    {['mlfq', 'static_aging'].includes(r.policy) ? '升 ' + r.age_boost : '—'}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : (
          <Empty>当前快照中没有匹配的派发记录</Empty>
        )}
      </div>
      {nodes
        .filter(([n]) => !node || node === n)
        .map(([n, q]) => (
          <details key={n}>
            <summary>{n} · 会话累计耗时与调度参数</summary>
            <DataView data={{ policy: q.policy, aging_s: q.aging_s, threshold_s: q.threshold_s, usage_ms: q.usage_ms }} compact />
          </details>
        ))}
    </main>
  )
}
