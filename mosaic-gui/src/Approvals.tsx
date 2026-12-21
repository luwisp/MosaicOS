import { useEffect, useState } from 'react'
import { ArrowRight, ArrowSquareOut, Check, Timer, X } from '@phosphor-icons/react'
import type { Cluster } from './cluster'
import { type Approval, type Event, clock, dateTime, errorText, id, shortUri } from './api'
import { CopyId, Empty, ErrorLine, Modal, useAction } from './ui'
import { DataView, formatCommand } from './StructuredData'

function ApprovalItem({ approval, cluster }: { approval: Approval; cluster: Cluster }) {
  const { client, notify, refresh, approvals, setDrawer } = cluster
  const [now, setNow] = useState(Date.now())
  const action = useAction()
  useEffect(() => {
    const timer = setInterval(() => setNow(Date.now()), 500)
    return () => clearInterval(timer)
  }, [])
  const remaining = Math.max(0, Math.ceil(approval.expires_at - now / 1000))
  function decide(approve: boolean) {
    void action.run(async () => {
      if (approval.approval_id) {
        const result = {
          outcome: { outcome: 'selected', optionId: approve ? 'allow_once' : 'reject_once' },
          _meta: { taskId: approval.task_id },
        }
        await client.request('acp', { admin: true, body: { jsonrpc: '2.0', id: approval.approval_id, result } })
      } else {
        await client.request('approvals/' + id(approval.task_id), {
          admin: true,
          hub: approval.hub,
          body: { approve, actor: 'console' },
        })
      }
      notify(approve ? '已批准执行' : '已拒绝执行')
      if (approvals.length === 1) setDrawer(false)
      refresh()
    })
  }
  const { task_id, source, target, expires_at, level, hub, argv } = approval
  return (
    <section className="panel approval stack">
      <div className="row spread">
        <h3>
          <em>{level}</em> {hub ? '集群审批' : '本机审批'}
        </h3>
        <strong className={'row ' + (remaining < 10 ? 'red' : 'orange')}>
          <Timer />
          {remaining ? remaining + ' 秒' : '已过期'}
        </strong>
      </div>
      <div className="row path">
        <strong>{shortUri(source)}</strong>
        <ArrowRight />
        <strong>{shortUri(target)}</strong>
      </div>
      <dl className="fields">
        <dt>来源</dt>
        <dd>{source}</dd>
        <dt>目标</dt>
        <dd>{target}</dd>
        <dt>任务</dt>
        <dd>
          <CopyId value={task_id} />
        </dd>
        <dt>截止</dt>
        <dd>{dateTime(expires_at)}</dd>
      </dl>
      <div>
        <h4>{argv ? '执行命令' : '工具参数'}</h4>
        {Array.isArray(argv) ? (
          <pre className="terminal">$ {formatCommand(argv)}</pre>
        ) : (
          <DataView data={approval.params || approval} compact allowRaw />
        )}
      </div>
      <ErrorLine text={action.error} />
      <div className="actions">
        <button className="outline reject" disabled={!remaining || action.busy} onClick={() => decide(false)}>
          <X />
          拒绝
        </button>
        <button className="primary" disabled={!remaining || action.busy} onClick={() => decide(true)}>
          <Check />
          批准
        </button>
      </div>
    </section>
  )
}

export function ApprovalList({ cluster }: { cluster: Cluster }) {
  if (!cluster.client.admin)
    return (
      <div className="panel">
        <Empty>请使用管理令牌登录后查看审批</Empty>
      </div>
    )
  if (!cluster.approvals.length)
    return (
      <div className="panel">
        <Empty>暂无待审批请求</Empty>
      </div>
    )
  return (
    <div className="stack">
      {cluster.approvals.map((approval) => (
        <ApprovalItem key={approval.approval_id || approval.task_id} {...{ cluster, approval }} />
      ))}
    </div>
  )
}

export function ApprovalDrawer({ cluster, open }: { cluster: Cluster; open: () => void }) {
  if (!cluster.drawer) return null
  return (
    <Modal title={'待审批 · ' + cluster.approvals.length} drawer close={() => cluster.setDrawer(false)}>
      <ApprovalList cluster={cluster} />
      <button className="text row" onClick={open}>
        进入审批中心
        <ArrowSquareOut />
      </button>
    </Modal>
  )
}

export function ApprovalCenter({ cluster }: { cluster: Cluster }) {
  const { client, linked, approvals, taskRevision, stateRevision } = cluster
  const [events, setEvents] = useState<Event[]>([])
  const [error, setError] = useState('')
  const [hub, setHub] = useState(linked)
  const [all, setAll] = useState(false)
  const remote = hub && linked
  useEffect(() => {
    if (!client.admin) return
    let stale = false
    client
      .request<Event[]>('audit?limit=150', { admin: true, hub: remote })
      .then((data) => {
        if (!stale) {
          setEvents(data)
          setError('')
        }
      })
      .catch((error) => {
        if (!stale) setError(errorText(error))
      })
    return () => {
      stale = true
    }
  }, [client, remote, approvals.length, taskRevision, stateRevision])
  const items = events.filter((event) => all || event.type.includes('approval') || event.type.startsWith('policy_'))
  return (
    <main className="page stack">
      <div className="heading">
        <h1>审批中心</h1>
      </div>
      <div className="split">
        <div className="stack">
          <h2>
            待审批 <em>{approvals.length}</em>
          </h2>
          <ApprovalList cluster={cluster} />
        </div>
        {client.admin && (
          <div className="stack">
            <div className="row spread tools">
              <h2>审计记录</h2>
              <div className="row">
                <select
                  aria-label="审计来源"
                  value={remote ? 'core' : 'daemon'}
                  onChange={(e) => {
                    setHub(e.target.value === 'core')
                    setEvents([])
                  }}
                >
                  <option value="core" disabled={!linked}>
                    Core
                  </option>
                  <option value="daemon">本机</option>
                </select>
                <select
                  aria-label="事件类型"
                  value={all ? 'all' : 'approval'}
                  onChange={(e) => setAll(e.target.value === 'all')}
                >
                  <option value="approval">权限事件</option>
                  <option value="all">全部事件</option>
                </select>
              </div>
            </div>
            <ErrorLine text={error} />
            <section className="panel audit">
              {items.map((event) => (
                <details key={event.seq}>
                  <summary>
                    <time title={dateTime(event.ts)}>{clock(event.ts)}</time>
                    <strong>{event.type}</strong>
                  </summary>
                  <DataView data={event} compact allowRaw />
                </details>
              ))}
              {!items.length && <Empty>最近 150 条记录中暂无相关事件</Empty>}
            </section>
          </div>
        )}
      </div>
    </main>
  )
}
