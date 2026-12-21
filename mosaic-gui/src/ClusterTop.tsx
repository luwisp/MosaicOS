import { useEffect, useState } from 'react'
import {
  ArrowClockwise,
  ArrowUpRight,
  Cpu,
  Desktop,
  HardDrives,
  Pause,
  Play,
  Stop,
  TerminalWindow,
  Robot,
  MagnifyingGlass,
  X,
} from '@phosphor-icons/react'
import type { Cluster } from './cluster'
import { type Agent, type NodeStatus, id } from './api'
import { ErrorLine, Empty, Modal, State, useAction } from './ui'

const controls = {
  suspend: { name: '挂起', icon: Pause },
  resume: { name: '恢复', icon: Play },
  restart: { name: '重启', icon: ArrowClockwise },
  terminate: { name: '终止', icon: Stop },
}
type Operation = keyof typeof controls
type Target = { node: string; agent: Agent; op: Operation }

export function AgentMark({ kind }: { kind: string }) {
  const Icon = kind === 'cli' ? TerminalWindow : kind === 'mock' ? Robot : Cpu
  return (
    <span className={'agent-icon ' + kind}>
      <Icon size={18} />
    </span>
  )
}

function Lease({ value }: { value?: number | null }) {
  const [time, setTime] = useState(value || 0)
  useEffect(() => {
    const end = Date.now() + (value || 0) * 1000
    setTime(value || 0)
    const timer = setInterval(() => setTime(Math.max(0, end - Date.now()) / 1000), 500)
    return () => clearInterval(timer)
  }, [value])
  return (
    <span className="lease">
      租约 <b>{value == null ? '—' : time.toFixed(1) + ' s'}</b>
    </span>
  )
}

function MapPanel({ cluster, selected, pick }: { cluster: Cluster; selected: string; pick: (value: string) => void }) {
  const { core, local, nodes, linked } = cluster
  const width = Math.max(610, nodes.length * 242)
  return (
    <div className="panel diagram">
      <div className="map-content" style={{ minWidth: width }}>
        <div className={'core ' + (linked ? '' : 'lost')}>
          <Cpu size={22} /> Mosaic Core <span>{linked ? core?.queue?.policy.toUpperCase() || '…' : '未连接'}</span>
        </div>
        <svg viewBox={'0 0 ' + width + ' 52'} preserveAspectRatio="none" className="links" aria-hidden>
          {nodes.map((node, index) => {
            const start = width / 2
            const end = ((index + 0.5) * width) / nodes.length
            const r = Math.sign(end - start) * 9
            const d = 'M' + start + ' 0V17q0 9 ' + r + ' 9H' + (end - r) + 'q' + r + ' 0 ' + r + ' 9V52'
            return (
              <g key={node.node} className={node.online && linked ? 'joined' : ''}>
                <path d={d} />
                {node.online && linked && <path className="trace" d={d} />}
              </g>
            )
          })}
        </svg>
        <div className="node-list">
          {nodes.map((node) => {
            const localNode = node.node === local.node
            const Icon = localNode ? Desktop : HardDrives
            return (
              <button
                key={node.node}
                className="node"
                onClick={() => pick(selected === node.node ? '' : node.node)}
                aria-pressed={selected === node.node}
                aria-label={'筛选节点 ' + node.node}
              >
                <div className="row spread">
                  <strong className="row">
                    <Icon size={19} />
                    <span className="ellipsis">{node.node}</span>
                    {localNode && <em>本机</em>}
                  </strong>
                  <State state={node.state || 'OFFLINE'} />
                </div>
                <div className="row spread muted">
                  <span>
                    <b>{node.agents.filter((a) => node.online && a.state === 'RUNNING').length}</b> /{' '}
                    {node.agents.length} Agent 运行中
                  </span>
                  {node.online && linked ? (
                    <Lease value={node.lease_remaining} />
                  ) : (
                    <span>{localNode ? '待同步 ' + local.outbox : '租约不可用'}</span>
                  )}
                </div>
              </button>
            )
          })}
        </div>
      </div>
    </div>
  )
}

function allowed(op: Operation, node: NodeStatus, agent: Agent) {
  if (!node.online) return false
  if (op === 'suspend') return agent.state === 'RUNNING'
  if (op === 'resume') return agent.state === 'SUSPENDED'
  return op === 'restart' || agent.state !== 'TERMINATED'
}

export function ClusterTop({ cluster, open }: { cluster: Cluster; open: (uri: string) => void }) {
  const { client, local, core, nodes, refresh, notify, linked } = cluster
  const [selected, pick] = useState('')
  const [query, search] = useState('')
  const [confirmation, setConfirmation] = useState<Target>()
  const action = useAction()
  const rows = nodes
    .filter((n) => !selected || selected === n.node)
    .flatMap((node) =>
      node.agents
        .filter((a) =>
          [a.name, a.kind, a.state, node.node].join(' ').toLowerCase().includes(query.trim().toLowerCase()),
        )
        .map((agent) => ({ node, agent })),
    )

  function invoke({ node, agent, op }: Target) {
    setConfirmation(undefined)
    void action.run(async () => {
      const hub = node !== local.node
      await client.request((hub ? 'nodes/' + id(node) + '/' : '') + 'agents/' + id(agent.name) + '/' + op, {
        admin: true,
        hub,
        body: {},
      })
      notify(node + ' / ' + agent.name + ' · 已提交' + controls[op].name + '请求')
      refresh()
    })
  }

  return (
    <main className="page stack">
      <div className="heading row spread">
        <h1>集群拓扑</h1>
        <div className="row stats">
          <span>
            在线节点{' '}
            <b>
              {nodes.filter((n) => n.online).length}/{nodes.length}
            </b>
          </span>
          <span>
            在途任务 <b>{linked ? (core?.active.length ?? '—') : local.active.length}</b>
          </span>
          {core && linked && (
            <span>
              并发上限 <b>{core.queue.max_inflight}</b> / 节点
            </span>
          )}
        </div>
      </div>
      <MapPanel {...{ cluster, selected, pick }} />
      <div className="row spread tools">
        <h2>
          进程监控 <em>{rows.length}</em>
        </h2>
        <div className="row">
          {selected && (
            <button className="filter" onClick={() => pick('')}>
              {selected}
              <X />
            </button>
          )}
          <label className="with-icon search">
            <MagnifyingGlass />
            <input
              type="search"
              value={query}
              onChange={(e) => search(e.target.value)}
              aria-label="搜索进程"
              placeholder="搜索 Agent、节点或状态"
            />
          </label>
        </div>
      </div>
      <ErrorLine text={action.error} />
      <section className="panel table-wrap">
        <table className="processes">
          <thead>
            <tr>
              <th>Agent</th>
              <th>节点</th>
              <th>运行状态</th>
              <th>PID</th>
              <th>CPU 时间</th>
              <th>RSS</th>
              <th>重启</th>
              <th>进程控制</th>
            </tr>
          </thead>
          <tbody>
            {rows.map(({ node, agent }) => (
              <tr key={agent.uri}>
                <td>
                  <button className="agent-name" onClick={() => open(agent.uri)} title={'打开会话 · ' + agent.uri}>
                    <AgentMark kind={agent.kind} />
                    <span>
                      {agent.name}
                      <small>{agent.kind}</small>
                    </span>
                    <ArrowUpRight />
                  </button>
                </td>
                <td className="mono">{node.node}</td>
                <td>
                  <State state={node.online ? agent.state : 'OFFLINE'} />
                </td>
                <td>{(node.online && agent.pid) || '—'}</td>
                <td>
                  {node.online && agent.worker_cpu_seconds != null ? agent.worker_cpu_seconds.toFixed(2) + ' s' : '—'}
                </td>
                <td>
                  {node.online && agent.worker_rss_bytes != null
                    ? (agent.worker_rss_bytes / 1048576).toFixed(1) + ' MiB'
                    : '—'}
                </td>
                <td>{agent.restarts ?? '—'}</td>
                <td>
                  <div className="controls row">
                    {(Object.keys(controls) as Operation[]).map((op) => {
                      const { icon: Icon, name } = controls[op]
                      const target = { node: node.node, agent, op }
                      return (
                        <button
                          className={'icon ' + op}
                          key={op}
                          title={client.admin ? name : '需要管理令牌'}
                          aria-label={name + ' ' + node.node + '/' + agent.name}
                          disabled={!client.admin || action.busy || !allowed(op, node, agent)}
                          onClick={() =>
                            op === 'restart' || op === 'terminate' ? setConfirmation(target) : invoke(target)
                          }
                        >
                          <Icon weight="bold" />
                        </button>
                      )
                    })}
                  </div>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!rows.length && <Empty>没有符合条件的进程</Empty>}
      </section>
      {!client.admin && <div className="footnote">进程控制需要管理令牌。</div>}
      {confirmation && (
        <Modal title={controls[confirmation.op].name + '进程'} close={() => setConfirmation(undefined)}>
          <p>
            确定要{controls[confirmation.op].name} {confirmation.node} / {confirmation.agent.name}{' '}
            吗？正在处理的任务会中断。
          </p>
          <div className="actions">
            <button className="outline" onClick={() => setConfirmation(undefined)}>
              取消
            </button>
            <button className="danger" onClick={() => invoke(confirmation)}>
              确认{controls[confirmation.op].name}
            </button>
          </div>
        </Modal>
      )}
    </main>
  )
}
