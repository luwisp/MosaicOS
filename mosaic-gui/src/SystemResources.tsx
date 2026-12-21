import { useCallback, useEffect, useState } from 'react'
import { HardDrives, ArrowUpRight, Plus, PencilSimple, Trash, ArrowsClockwise } from '@phosphor-icons/react'
import { dateTime, errorText, type Client } from './api'
import {
  coordinator,
  type AgentKind,
  type AgentResource,
  type AgentSpecInput,
  type ResourceSnapshot,
  type ServerResource,
} from './coordinatorApi'
import { go } from './runs'
import { CopyId } from './ui'

const memory = (value: number) => (value >= 1024 ? (value / 1024).toFixed(1) + ' GiB' : value + ' MiB')

const HARNESS_MODELS = ['qwen4-35b-a3b', 'glm-5.4', 'kimi-k2.5']
const isHarness = (agent: AgentResource) => agent.kind === 'dsh' || agent.kind === 'opencode' || agent.kind === 'claude'
const defaultKind = (node: string): AgentKind => (node === 'c' ? 'opencode' : node === 'd' ? 'claude' : 'dsh')

function Gauge({ label, pct, caption }: { label: string; pct: number | null; caption: string }) {
  return (
    <div className="co-meter">
      <div className="co-line">
        <b>{label}</b>
        <strong>{pct == null ? '—' : pct + '%'}</strong>
      </div>
      <div className="co-track">
        {pct != null && <div style={{ width: Math.max(0, Math.min(100, pct)) + '%' }} />}
      </div>
      <small>{caption}</small>
    </div>
  )
}

interface EditorProps {
  mode: 'create' | 'edit'
  servers: ServerResource[]
  initialNode: string
  agent?: AgentResource
  client: Client
  onDone: (node: string, uri?: string) => void
  onCancel: () => void
}

function AgentEditor({ mode, servers, initialNode, agent, client, onDone, onCancel }: EditorProps) {
  const spec = agent?.spec || {}
  const [node, setNode] = useState(initialNode)
  const [name, setName] = useState(agent?.name || '')
  const [kind, setKind] = useState<AgentKind>(agent?.kind === 'opencode' || agent?.kind === 'claude' || agent?.kind === 'dsh' ? agent.kind : defaultKind(initialNode))
  const [tagsText, setTagsText] = useState((agent?.tags || []).filter((t) => t !== agent?.kind).join(', '))
  const [description, setDescription] = useState(agent?.description || spec.description || '')
  const [model, setModel] = useState(spec.model || HARNESS_MODELS[0])
  const [saving, setSaving] = useState(false)
  const [err, setErr] = useState('')

  async function submit(e: React.FormEvent) {
    e.preventDefault()
    setErr('')
    const cleanName = name.trim()
    if (mode === 'create' && !cleanName) {
      setErr('请填写 Agent 名称（字母、数字、下划线或短横线）')
      return
    }
    const tags = tagsText
      .split(/[,，\s]+/)
      .map((s) => s.trim())
      .filter(Boolean)
    const api = coordinator(client)
    setSaving(true)
    try {
      const config = { kind, tags, model, description: description.trim() }
      if (mode === 'create') {
        const body: AgentSpecInput = { name: cleanName, ...config }
        const created = await api.addAgent(node, body)
        onDone(node, created.uri)
      } else if (agent) {
        const updated = await api.updateAgent(node, agent.name, config)
        onDone(node, updated.uri)
      }
    } catch (e2) {
      setErr(errorText(e2))
    } finally {
      setSaving(false)
    }
  }

  return (
    <form className="co-form" onSubmit={submit}>
      <div className="co-line">
        <h2>{mode === 'create' ? '接入新 Harness' : `编辑 Agent · ${agent?.name}`}</h2>
        <button type="button" onClick={onCancel}>取消</button>
      </div>
      {err && <p role="alert">{err}</p>}
      <div className="co-form-grid">
        <label className="co-field">
          <span>所属服务器</span>
          <select value={node} disabled={mode === 'edit'} onChange={(e) => {
            setNode(e.target.value)
            setKind(defaultKind(e.target.value))
          }}>
            {servers.map((s) => (
              <option key={s.node} value={s.node}>
                {s.node} {s.online ? '(在线)' : '(离线)'}
              </option>
            ))}
          </select>
        </label>
        <label className="co-field">
          <span>Agent 名称</span>
          <input
            value={name}
            disabled={mode === 'edit'}
            placeholder="例如: coder_fast / reviewer"
            onChange={(e) => setName(e.target.value)}
          />
        </label>
        <label className="co-field">
          <span>运行类型</span>
          <select value={kind} onChange={(e) => setKind(e.target.value as AgentKind)}>
            <option value="dsh">DSH</option>
            <option value="opencode">OpenCode</option>
            <option value="claude">Claude Code</option>
          </select>
        </label>
        <label className="co-field">
          <span>能力标签</span>
          <input
            value={tagsText}
            placeholder="例如: coding, fast, review, gpu"
            onChange={(e) => setTagsText(e.target.value)}
          />
        </label>
      </div>
      <label className="co-field">
        <span>能力描述</span>
        <input
          value={description}
          placeholder="例如：核算订单并记录结果"
          onChange={(e) => setDescription(e.target.value)}
        />
      </label>
      <label className="co-field">
        <span>模型</span>
        <select value={model} onChange={(e) => setModel(e.target.value)}>
          {HARNESS_MODELS.map((id) => <option key={id} value={id}>{id}</option>)}
        </select>
      </label>
      <div className="co-actions">
        <button type="submit" disabled={saving}>
          {saving ? '保存并热生效中…' : mode === 'create' ? '接入并启动' : '保存修改'}
        </button>
        <button type="button" onClick={onCancel} disabled={saving}>
          取消
        </button>
      </div>
    </form>
  )
}

function Server({
  server: s,
  choose,
  onAdd,
}: {
  server: ServerResource
  choose: (uri: string) => void
  onAdd?: () => void
}) {
  const r = s.resources
  return (
    <>
      <div className="co-line">
        <h2>
          <HardDrives />
          {s.node}
          <span className="co-tag" data-state={s.online ? 'completed' : 'canceled'}>
            {s.online ? '在线' : '离线'}
          </span>
        </h2>
        {onAdd && <button type="button" disabled={!s.online} onClick={onAdd}><Plus /> 接入 Harness</button>}
      </div>
      <p>
        活跃任务 {s.active_tasks} · 实例 {s.instances}
        {r.sample_age_s != null && ' · 采样于 ' + r.sample_age_s + ' 秒前'}
      </p>
      <div className="co-meters">
        <Gauge label="CPU" pct={r.cpu_used_pct} caption={r.cpu_m / 1000 + ' 核'} />
        <Gauge label="内存" pct={r.mem_used_pct} caption={memory(r.mem_mib)} />
        <Gauge
          label="GPU 显存"
          pct={r.gpu_used_pct}
          caption={[
            r.gpu_name,
            memory(r.gpu_mib),
            r.gpu_util_pct != null ? 'GPU 利用率 ' + r.gpu_util_pct + '%' : '',
          ]
            .filter(Boolean)
            .join(' · ')}
        />
        <Gauge
          label="磁盘可用"
          pct={null}
          caption={r.disk_mib == null ? '暂无数据' : memory(r.disk_mib) + ' 可用'}
        />
      </div>
      <h3>Harness 代理 · {s.agents.length}</h3>
      {s.agents.map((a) => (
        <button key={a.uri} className="co-item" onClick={() => choose(a.uri)}>
          <span className="co-line">
            <b>{a.name}</b>
            <small>
              {a.kind} · {a.state} · {a.session_count} 个会话
            </small>
          </span>
          {a.description && <small>{a.description}</small>}
        </button>
      ))}
    </>
  )
}

function Agent({
  node,
  online,
  agent: a,
  client,
  onEdit,
  onMutated,
}: {
  node: string
  online: boolean
  agent: AgentResource
  client: Client
  onEdit: () => void
  onMutated: (removed?: boolean) => void
}) {
  const [busy, setBusy] = useState('')
  const [err, setErr] = useState('')
  const spec = a.spec || {}

  async function restart() {
    setErr('')
    setBusy('restart')
    try {
      await coordinator(client).controlAgent(node, a.name, 'restart')
      onMutated(false)
    } catch (e) {
      setErr(errorText(e))
    } finally {
      setBusy('')
    }
  }

  async function remove() {
    if (!window.confirm(`确定从 ${node} 移除 Agent「${a.name}」吗？`)) return
    setErr('')
    setBusy('remove')
    try {
      await coordinator(client).removeAgent(node, a.name)
      onMutated(true)
    } catch (e) {
      setErr(errorText(e))
    } finally {
      setBusy('')
    }
  }

  return (
    <>
      <div className="co-line">
        <h2>
          {a.name}
          <span className="co-tag">{a.kind}</span>
          <span className="co-tag">{a.state}</span>
        </h2>
        <div className="co-actions">
          <button type="button" disabled={!online || !!busy} onClick={onEdit}>
            <PencilSimple /> 编辑
          </button>
          <button type="button" disabled={!online || !!busy} onClick={restart}>
            <ArrowsClockwise /> {busy === 'restart' ? '重启中…' : '重启'}
          </button>
          <button type="button" disabled={!online || !!busy} onClick={remove}>
            <Trash /> {busy === 'remove' ? '移除中…' : '移除'}
          </button>
        </div>
      </div>
      {err && <p role="alert">{err}</p>}
      {a.unavailable_reason && <p role="alert">{a.unavailable_reason}</p>}
      <div className="agent-meta-card">
        <dl className="kv-grid kv-compact">
          <div className="kv-row">
            <dt>地址</dt>
            <dd><CopyId value={a.uri} /></dd>
          </div>
          {spec.model && (
            <div className="kv-row">
              <dt>模型</dt>
              <dd><b>{spec.model}</b></dd>
            </div>
          )}
          {a.description && (
            <div className="kv-row">
              <dt>描述</dt>
              <dd>{a.description}</dd>
            </div>
          )}
          {a.tags.length > 0 && (
            <div className="kv-row">
              <dt>标签</dt>
              <dd>
                <div className="co-wrap">
                  {a.tags.map((t) => (
                    <span className="co-tag" key={t}>
                      {t}
                    </span>
                  ))}
                </div>
              </dd>
            </div>
          )}
        </dl>
      </div>
      <h3>会话 · {a.session_count}</h3>
      {!a.sessions.length && <p>暂无会话</p>}
      {a.sessions.map((s) => (
        <button
          className="co-item"
          key={s.session_id}
          disabled={!s.run_id}
          onClick={() => s.run_id && go('workbench/' + s.run_id)}
        >
          <span className="co-line">
            <strong>{s.step_title || s.session_id}</strong>
            <span className="co-tag">{s.state}</span>
            {s.run_id && <ArrowUpRight />}
          </span>
          <span>{s.preview}</span>
          <small>
            {dateTime(s.updated_at)} · {s.run_id || '未关联任务'}
          </small>
        </button>
      ))}
    </>
  )
}

export function SystemResources({ client }: { client: Client }) {
  const [data, setData] = useState<ResourceSnapshot>()
  const [error, setError] = useState('')
  const [selection, setSelection] = useState<{ node: string; uri?: string }>()
  const [editor, setEditor] = useState<{ mode: 'create' | 'edit'; node: string; agent?: AgentResource } | null>(null)

  const refresh = useCallback(async () => {
    try {
      const next = await coordinator(client).resources()
      const servers = next.servers.map((server) => ({
        ...server,
        agents: server.agents.filter(isHarness),
      }))
      setData({ ...next, servers, agent_count: servers.reduce((count, server) => count + server.agents.length, 0) })
      setError('')
    } catch (e) {
      setError(errorText(e))
    }
  }, [client])

  useEffect(() => {
    let closed = false
    let timer: number
    async function loop() {
      if (!closed) await refresh()
      if (!closed) timer = window.setTimeout(loop, 3000)
    }
    void loop()
    return () => {
      closed = true
      clearTimeout(timer)
    }
  }, [refresh])

  const server = data?.servers.find((s) => s.node === selection?.node) ?? data?.servers[0]
  const agent = server?.agents.find((a) => server.node === selection?.node && a.uri.split('#')[0] === selection.uri?.split('#')[0])

  return (
    <div className="co">
      <div className="co-wrap co-toolbar">
        <h1>系统资源</h1>
        {data && (
          <small>
            {data.online_servers}/{data.server_count} 台在线 · {data.agent_count} 个代理 ·{' '}
            {dateTime(data.updated_at)} 更新
          </small>
        )}
      </div>
      {error && <p role="alert">{error}</p>}
      {!data && !error && <p>加载中…</p>}
      {data && !server && <p>暂无服务器</p>}
      {data && server && (
        <div className="co-directory">
          <div className="co-tree">
            {data.servers.map((s) => (
              <div key={s.node}>
                <button
                  aria-pressed={!editor && server === s && !agent}
                  onClick={() => {
                    setEditor(null)
                    setSelection({ node: s.node })
                  }}
                >
                  <span className="co-dot" data-on={s.online} title={s.online ? '在线' : '离线'} />
                  <b>{s.node}</b>
                  {s.resources.gpu_mib > 0 && <span className="co-tag">GPU</span>}
                  <small>{s.agents.length} 代理</small>
                </button>
                <div className="co-branch">
                  {s.agents.map((a) => (
                    <button
                      key={a.uri}
                      aria-pressed={!editor && a === agent}
                      onClick={() => {
                        setEditor(null)
                        setSelection({ node: s.node, uri: a.uri })
                      }}
                    >
                      <span
                        className="co-dot"
                        data-on={s.online && !a.unavailable_reason && a.state?.toLowerCase() === 'running'}
                        title={a.state}
                      />
                      {a.name}
                      <small>{a.kind}</small>
                      <span className="co-tag">{a.session_count}</span>
                    </button>
                  ))}
                </div>
              </div>
            ))}
          </div>
          <div className="co-detail">
            {editor ? (
              <AgentEditor
                mode={editor.mode}
                servers={data.servers}
                initialNode={editor.node}
                agent={editor.agent}
                client={client}
                onCancel={() => setEditor(null)}
                onDone={(node, uri) => {
                  setEditor(null)
                  setSelection({ node, uri })
                  void refresh()
                }}
              />
            ) : agent ? (
              <Agent
                node={server.node}
                online={server.online}
                agent={agent}
                client={client}
                onEdit={() => setEditor({ mode: 'edit', node: server.node, agent })}
                onMutated={(removed) => {
                  if (removed) setSelection({ node: server.node })
                  void refresh()
                }}
              />
            ) : (
              <Server
                server={server}
                choose={(uri) => setSelection({ node: server.node, uri })}
                onAdd={data.planner_harness ? () => setEditor({ mode: 'create', node: server.node }) : undefined}
              />
            )}
          </div>
        </div>
      )}
    </div>
  )
}
