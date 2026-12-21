import { useEffect, useState } from 'react'
import { Clock, Database, GitBranch, MagnifyingGlass, PencilSimple, Plus, Stack, Trash } from '@phosphor-icons/react'
import {
  type Entry,
  type Mode,
  type Memory,
  type Trigger,
  type Client,
  dateTime,
  errorText,
  shortUri,
  pretty,
  id,
} from './api'
import { CopyId, Empty, ErrorLine, Modal, Priority, useAction } from './ui'
import { DataView } from './StructuredData'
import { Markdown } from './Markdown'
import type { Cluster } from './cluster'

function useRows<T>(client: Client, path: string, revision: number) {
  const [rows, setRows] = useState<T[]>([])
  const [error, setError] = useState('')
  const [loaded, setLoaded] = useState('')
  useEffect(() => {
    if (!path) return
    let stale = false
    client
      .request<T[]>(path)
      .then((data) => {
        if (!stale) {
          setRows(data)
          setLoaded(path)
          setError('')
        }
      })
      .catch((error) => {
        if (!stale) {
          setError(errorText(error))
          setLoaded(path)
          setRows([])
        }
      })
    return () => {
      stale = true
    }
  }, [client, path, revision])
  return {
    rows: loaded === path && path ? rows : [],
    error: loaded === path ? error : '',
    loading: path && loaded !== path,
  }
}

function StateEditor({
  cluster,
  entry,
  close,
  saved,
}: {
  cluster: Cluster
  entry: Entry
  close: () => void
  saved: (entry: Entry) => void
}) {
  const [ns, setNs] = useState(entry.ns)
  const [key, setKey] = useState(entry.key)
  const [value, setValue] = useState(pretty(entry.value))
  const [version, setVersion] = useState(entry.version)
  const [latest, setLatest] = useState<Entry>()
  const action = useAction()
  const editing = version > 0
  return (
    <Modal title={editing ? '编辑共享状态 · v' + version : '新增共享状态'} close={close}>
      <form
        className="stack"
        onSubmit={(e) => {
          e.preventDefault()
          void action.run(async () => {
            const path = 'state/' + id(ns) + '/' + id(key)
            const body = { value: JSON.parse(value), actor: 'console', expected_version: version }
            try {
              saved(await cluster.client.request<Entry>(path, { method: 'PUT', body }))
            } catch (error) {
              if (errorText(error).includes('VERSION_CONFLICT')) setLatest(await cluster.client.request<Entry>(path))
              throw error
            }
          })
        }}
      >
        <label>
          命名空间
          <input
            required
            maxLength={160}
            disabled={!!latest}
            value={ns}
            readOnly={editing}
            onChange={(e) => setNs(e.target.value)}
            placeholder="例如 build:demo"
          />
        </label>
        <label>
          键名
          <input
            required
            maxLength={160}
            disabled={!!latest}
            value={key}
            readOnly={editing}
            onChange={(e) => setKey(e.target.value)}
          />
        </label>
        <label>
          值 · JSON
          <textarea
            aria-label="值 · JSON"
            required
            rows={6}
            className="mono"
            value={value}
            onChange={(e) => setValue(e.target.value)}
          />
        </label>
        <ErrorLine text={action.error} />
        {latest && (
          <div className="stack">
            <strong>最新版本 v{latest.version}</strong>
            <DataView data={latest.value} compact />
            <button
              className="text"
              type="button"
              onClick={() => {
                setVersion(latest.version)
                setLatest(undefined)
                action.setError('')
              }}
            >
              保留草稿，以 v{latest.version} 为基准重新编辑
            </button>
          </div>
        )}
        <div className="actions">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button disabled={action.busy || !!latest} className="primary">
            保存
          </button>
        </div>
      </form>
    </Modal>
  )
}

function Shared({ cluster }: { cluster: Cluster }) {
  const { client, stateRevision, linked, refresh, notify } = cluster
  const [selected, select] = useState('')
  const [edit, setEdit] = useState<Entry>()
  const spaces = useRows<string>(client, 'state', stateRevision)
  const ns = spaces.rows.includes(selected) ? selected : spaces.rows[0]
  const entries = useRows<Entry>(client, ns ? 'state/' + id(ns) : '', stateRevision)
  return (
    <div className="stack">
      <div className="row spread wrap tools">
        <label className="row">
          命名空间
          <select value={ns || ''} onChange={(e) => select(e.target.value)}>
            {!ns && <option value="">{spaces.loading ? '读取中…' : '暂无命名空间'}</option>}
            {spaces.rows.map((name) => (
              <option key={name}>{name}</option>
            ))}
          </select>
        </label>
        <button
          className="primary"
          onClick={() =>
            setEdit({
              ns: ns || (linked ? '' : 'local:'),
              key: '',
              version: 0,
              value: {},
              updated_at: 0,
              updated_by: '',
            })
          }
        >
          <Plus />
          新增键值
        </button>
      </div>
      <ErrorLine text={spaces.error || entries.error} />
      <section className="panel table-wrap">
        <table className="entries state-entries">
          <thead>
            <tr>
              <th>键名</th>
              <th>值</th>
              <th>版本</th>
              <th>更新者</th>
              <th>更新时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {entries.rows.map((row) => (
              <tr key={row.key}>
                <td>
                  <strong>{row.key}</strong>
                </td>
                <td>
                  <DataView data={row.value} compact />
                </td>
                <td>v{row.version}</td>
                <td>{row.updated_by}</td>
                <td>{dateTime(row.updated_at)}</td>
                <td>
                  <button className="outline" onClick={() => setEdit(row)}>
                    <PencilSimple />
                    编辑
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!entries.rows.length && <Empty>{spaces.loading || entries.loading ? '读取中…' : '暂无共享状态'}</Empty>}
      </section>
      {!linked && <p className="footnote">当前仅显示本机 local: 命名空间。</p>}
      {edit && (
        <StateEditor
          cluster={cluster}
          entry={edit}
          close={() => setEdit(undefined)}
          saved={(entry) => {
            select(entry.ns)
            setEdit(undefined)
            notify('已保存 ' + entry.key + ' · v' + entry.version)
            refresh()
          }}
        />
      )}
    </div>
  )
}

function MemoryEditor({ cluster, memory, close }: { cluster: Cluster; memory: Memory; close: () => void }) {
  const { scope, owner } = memory
  const [key, setKey] = useState(memory.key)
  const [content, setContent] = useState(memory.content)
  const [tags, setTags] = useState(memory.tags.join(', '))
  const action = useAction()
  return (
    <Modal title={(memory.key ? '编辑记忆' : '写入记忆') + ' · ' + owner} close={close}>
      <form
        className="stack"
        onSubmit={(e) => {
          e.preventDefault()
          void action.run(async () => {
            const body = {
              content,
              tags: tags
                .split(/[,，]/)
                .map((tag) => tag.trim())
                .filter(Boolean),
            }
            await cluster.client.request('memory/' + scope + '/' + id(owner) + '/' + id(key), { body, method: 'PUT' })
            cluster.notify('已保存 ' + key)
            cluster.refresh()
            close()
          })
        }}
      >
        <label>
          键名
          <input
            required
            maxLength={160}
            readOnly={!!memory.key}
            value={key}
            onChange={(e) => setKey(e.target.value)}
          />
        </label>
        <label>
          记忆内容
          <textarea
            aria-label="记忆内容"
            required
            maxLength={65536}
            rows={6}
            value={content}
            onChange={(e) => setContent(e.target.value)}
          />
        </label>
        <label>
          标签
          <input value={tags} placeholder="用逗号分隔" onChange={(e) => setTags(e.target.value)} />
        </label>
        <ErrorLine text={action.error} />
        <div className="actions">
          <button type="button" className="outline" onClick={close}>
            取消
          </button>
          <button className="primary" disabled={action.busy}>
            保存
          </button>
        </div>
      </form>
    </Modal>
  )
}

function Memories({ cluster }: { cluster: Cluster }) {
  const [scope, setScope] = useState<Mode>('persistent')
  const [owner, setOwner] = useState('global')
  const [q, setQ] = useState('')
  const [tag, setTag] = useState('')
  const [entry, edit] = useState<Memory>()
  const [query, setQuery] = useState('')
  const options =
    scope === 'session'
      ? cluster.tasks.map((t) => t.session_id)
      : ['global', ...cluster.nodes.flatMap((n) => n.agents.map((a) => a.name))]
  useEffect(() => {
    const timer = setTimeout(() => {
      setQuery(
        owner ? 'memory/query?' + new URLSearchParams({ owner, scope, ...(q && { q }), ...(tag && { tag }) }) : '',
      )
    }, 280)
    return () => clearTimeout(timer)
  }, [owner, scope, q, tag])
  const data = useRows<Memory>(cluster.client, query, cluster.stateRevision)
  return (
    <div className="stack">
      <div className="row wrap tools">
        <select
          value={scope}
          aria-label="记忆范围"
          onChange={(e) => {
            const scope = e.target.value as Mode
            setScope(scope)
            setOwner(scope === 'persistent' ? 'global' : cluster.tasks[0]?.session_id || '')
          }}
        >
          <option value="persistent">持久记忆</option>
          <option value="session">会话记忆</option>
        </select>
        <input
          list="owners"
          aria-label="归属"
          placeholder={scope === 'session' ? '会话 ID' : 'Agent 名称或 global'}
          value={owner}
          onChange={(e) => setOwner(e.target.value)}
        />
        <datalist id="owners">
          {Array.from(new Set(options)).map((value) => (
            <option key={value} value={value} />
          ))}
        </datalist>
        <label className="with-icon">
          <MagnifyingGlass />
          <input
            aria-label="关键词"
            type="search"
            placeholder="搜索内容"
            value={q}
            onChange={(e) => setQ(e.target.value)}
          />
        </label>
        <input
          type="search"
          aria-label="筛选标签"
          placeholder="筛选标签"
          value={tag}
          onChange={(e) => setTag(e.target.value)}
        />
        <button
          className="primary push"
          disabled={!owner}
          onClick={() => edit({ scope, owner, key: '', content: '', tags: [], updated_at: 0 })}
        >
          <Plus />
          写入记忆
        </button>
      </div>
      <ErrorLine text={data.error} />
      <section className="panel table-wrap">
        <table className="entries memory-entries">
          <thead>
            <tr>
              <th>键名</th>
              <th>内容</th>
              <th>标签</th>
              <th>更新时间</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {data.rows.map((row) => (
              <tr key={row.key}>
                <td>
                  <strong>{row.key}</strong>
                </td>
                <td>
                  <Markdown text={row.content} compact />
                </td>
                <td>
                  {row.tags.map((tag, i) => (
                    <em key={i}>{tag}</em>
                  ))}
                </td>
                <td>{dateTime(row.updated_at)}</td>
                <td>
                  <button className="outline" onClick={() => edit(row)}>
                    <PencilSimple />
                    编辑
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!data.rows.length && <Empty>{!owner ? '请填写归属' : data.loading ? '读取中…' : '暂无匹配的记忆'}</Empty>}
      </section>
      {entry && <MemoryEditor cluster={cluster} memory={entry} close={() => edit(undefined)} />}
    </div>
  )
}

function NewTrigger({ cluster, close }: { cluster: Cluster; close: () => void }) {
  const global = cluster.tasks.filter((task) => !task.task_id.startsWith('l-'))
  const [kind, change] = useState<Trigger['kind']>('timer')
  const [session, setSession] = useState(global[0]?.session_id || '')
  const [after, setAfter] = useState('')
  const [onState, setOnState] = useState('completed')
  const [interval, setInterval] = useState(60)
  const [priority, setPriority] = useState(2)
  const [payload, setPayload] = useState('{"text": ""}')
  const action = useAction()
  const sessions = [...new Map(global.map((task) => [task.session_id, task.target])).entries()]
  return (
    <Modal title="新增触发器" close={close}>
      <form
        className="stack"
        onSubmit={(e) => {
          e.preventDefault()
          void action.run(async () => {
            const condition = kind === 'timer' ? { interval_s: interval } : { after_task_id: after, on_state: onState }
            const body = { kind, session_id: session, priority, payload: JSON.parse(payload), ...condition }
            await cluster.client.request('triggers', { body })
            cluster.notify('已新增触发器')
            cluster.refresh()
            close()
          })
        }}
      >
        <div className="row">
          <label>
            触发方式
            <select value={kind} onChange={(e) => change(e.target.value as Trigger['kind'])}>
              <option value="timer">定时 · Timer</option>
              <option value="dependency">依赖 · Dependency</option>
            </select>
          </label>
          <label>
            任务优先级
            <Priority value={priority} change={setPriority} />
          </label>
        </div>
        <label>
          下游会话 ID
          <input
            required
            list="sessions"
            placeholder="选择已有跨机会话，或输入会话 ID"
            value={session}
            onChange={(e) => setSession(e.target.value)}
          />
        </label>
        <datalist id="sessions">
          {sessions.map(([sid, target]) => (
            <option key={sid} value={sid}>
              {shortUri(target)}
            </option>
          ))}
        </datalist>
        {kind === 'timer' ? (
          <label>
            触发周期（秒）
            <input
              required
              min=".001"
              step="any"
              type="number"
              value={interval}
              onChange={(e) => setInterval(+e.target.value)}
            />
          </label>
        ) : (
          <>
            <label>
              前置任务 ID
              <input required list="parents" value={after} onChange={(e) => setAfter(e.target.value)} />
            </label>
            <datalist id="parents">
              {global.map((task) => (
                <option key={task.task_id} value={task.task_id}>
                  {shortUri(task.target)}
                </option>
              ))}
            </datalist>
            <label>
              终态条件
              <select value={onState} onChange={(e) => setOnState(e.target.value)}>
                {['completed', 'failed', 'canceled', 'rejected'].map((value) => (
                  <option key={value}>{value}</option>
                ))}
              </select>
            </label>
          </>
        )}
        <label>
          任务参数 · JSON
          <textarea
            aria-label="任务参数 · JSON"
            className="mono"
            required
            rows={4}
            value={payload}
            onChange={(e) => setPayload(e.target.value)}
          />
        </label>
        <ErrorLine text={action.error} />
        <div className="actions">
          <button className="outline" type="button" onClick={close}>
            取消
          </button>
          <button className="primary" disabled={action.busy}>
            创建
          </button>
        </div>
      </form>
    </Modal>
  )
}

function Triggers({ cluster }: { cluster: Cluster }) {
  const { linked, client, refresh, stateRevision, taskRevision } = cluster
  const [creating, create] = useState(false)
  const [removing, remove] = useState<Trigger>()
  const action = useAction()
  const data = useRows<Trigger>(client, linked ? 'triggers' : '', stateRevision + taskRevision)
  if (!linked)
    return (
      <div className="panel">
        <Empty>连接 Core 后可管理触发器</Empty>
      </div>
    )
  return (
    <div className="stack">
      <div className="row spread wrap tools">
        <span className="muted">
          已启用 {data.rows.filter((t) => t.enabled).length} / {data.rows.length}
        </span>
        <button className="primary" onClick={() => create(true)}>
          <Plus />
          新增触发器
        </button>
      </div>
      <ErrorLine text={data.error} />
      <section className="panel table-wrap">
        <table className="rules">
          <thead>
            <tr>
              <th>触发方式</th>
              <th>下游会话</th>
              <th>执行条件</th>
              <th>优先级</th>
              <th>状态</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {data.rows.map((row) => (
              <tr key={row.id}>
                <td>
                  <div className="row">
                    {row.kind === 'timer' ? <Clock /> : <GitBranch />}
                    {row.kind}
                  </div>
                  <CopyId value={row.id} label={row.id.slice(0, 10)} />
                </td>
                <td>
                  <CopyId value={row.session_id} label={row.session_id.slice(0, 12)} />
                  <details>
                    <summary>任务参数</summary>
                    <DataView data={row.payload} compact allowRaw />
                  </details>
                </td>
                <td>
                  {row.kind === 'timer' ? (
                    <>
                      每 {row.interval_s} 秒<small>下次 {dateTime(row.next_run_at)}</small>
                    </>
                  ) : (
                    <>
                      <CopyId value={row.after_task_id!} label={row.after_task_id?.slice(0, 12)} />
                      <small>{row.on_state}</small>
                    </>
                  )}
                </td>
                <td>P{row.priority}</td>
                <td>{row.enabled ? '已启用' : '已停用'}</td>
                <td>
                  <button
                    className="outline reject"
                    onClick={() => {
                      action.setError('')
                      remove(row)
                    }}
                  >
                    <Trash />
                    删除
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
        {!data.rows.length && <Empty>{data.loading ? '读取中…' : '暂无触发器'}</Empty>}
      </section>
      {creating && <NewTrigger cluster={cluster} close={() => create(false)} />}
      {removing && (
        <Modal title="删除触发器" close={() => remove(undefined)}>
          <p>确定要删除 {removing.id} 吗？</p>
          <ErrorLine text={action.error} />
          <div className="actions">
            <button className="outline" onClick={() => remove(undefined)}>
              取消
            </button>
            <button
              className="danger"
              disabled={action.busy}
              onClick={() =>
                void action.run(async () => {
                  await client.request('triggers/' + id(removing.id), { method: 'DELETE' })
                  remove(undefined)
                  refresh()
                  cluster.notify('已删除触发器')
                })
              }
            >
              确认删除
            </button>
          </div>
        </Modal>
      )}
    </div>
  )
}

const views = [
  { title: '共享状态', icon: Stack, component: Shared },
  { title: '记忆检索', icon: Database, component: Memories },
  { title: '触发器', icon: Clock, component: Triggers },
]
export function Inspector({ cluster }: { cluster: Cluster }) {
  const [index, setIndex] = useState(0)
  const View = views[index].component
  return (
    <main className="page stack">
      <div className="row spread heading wrap">
        <h1>状态与记忆</h1>
        <div className="tabs row">
          {views.map(({ title, icon: Icon }, i) => (
            <button key={title} aria-pressed={index === i} onClick={() => setIndex(i)}>
              <Icon />
              {title}
            </button>
          ))}
        </div>
      </div>
      <View key={String(cluster.linked)} cluster={cluster} />
    </main>
  )
}
