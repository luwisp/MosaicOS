export interface Agent {
  name: string
  uri: string
  kind: string
  state: string
  pid?: number
  instance_id?: string
  tags?: string[]
  restarts: number
  worker_cpu_seconds?: number
  worker_rss_bytes?: number
}

export interface NodeStatus {
  node: string
  agents: Agent[]
  online: boolean
  state?: string
  lease_remaining?: number | null
}

export interface Local {
  node: string
  state: string
  agents: Agent[]
  missed: number
  active: string[]
  outbox: number
}

export interface Hub {
  nodes: NodeStatus[]
  active: Task[]
  queue: { policy: string; max_inflight: number; aging_s: number; threshold_s: number }
}

export interface Task {
  task_id: string
  source: string
  target: string
  state: string
  session_id: string
  parent_id?: string | null
  origin_task_id?: string | null
  started_at?: number
  enqueued_at?: number
  ended_at?: number
  attempt?: number
  last_step?: number
  steps?: number
  result?: {
    text?: string
    stdout?: string
    stderr?: string
    truncated?: boolean
    returncode?: number
    resumed_from?: number
    executed_steps?: number[]
  }
  error?: string
  payload?: { text?: string; argv?: string[] }
}

export interface Approval {
  approval_id?: string
  task_id: string
  target: string
  source: string
  level: string
  expires_at: number
  argv?: string[]
  tool?: string
  params?: unknown
  hub?: boolean
}

export interface Event {
  acp?: { params?: { update?: { content?: { text?: string } } } }
  type: string
  node?: string
  ts: number
  seq?: number
  task_id?: string
  text?: string
  stream?: string
  tool?: string
  step?: number
  nodes?: NodeStatus[]
  target?: string
  state?: string
}

export type Mode = 'session' | 'persistent'
export interface Memory {
  scope: Mode
  owner: string
  key: string
  content: string
  tags: string[]
  updated_at: number
}
export interface Entry {
  ns: string
  key: string
  value: unknown
  version: number
  updated_by: string
  updated_at: number
}
export interface Trigger {
  id: string
  kind: 'timer' | 'dependency'
  session_id: string
  priority: number
  payload: unknown
  interval_s?: number
  next_run_at?: number
  after_task_id?: string
  on_state?: string
  enabled: boolean
}

export const id = encodeURIComponent
export const pretty = (value: unknown) => JSON.stringify(value, null, 2)
export const shortUri = (uri: string) => uri?.replace(/^mosaic:\/\//, '').split('#')[0]
export const homeNode = (uri: string) => shortUri(uri).split('/')[0]
export const terminal = (task: Task) => ['completed', 'failed', 'canceled', 'rejected'].includes(task.state)
export const dateTime = (ts?: number) => (ts ? new Date(ts * 1000).toLocaleString('zh-CN', { hour12: false }) : '—')
export const clock = (ts?: number) => (ts ? new Date(ts * 1000).toLocaleTimeString('zh-CN', { hour12: false }) : '—')

const hints: Record<string, string> = {
  UNAUTHORIZED: '令牌无效或已过期',
  ADMIN_REQUIRED: '请输入有效的管理令牌',
  OFFLINE: 'Core 未连接，此操作需要全局服务',
  VERSION_CONFLICT: '版本冲突，请核对最新值后重新编辑',
  APPROVAL_NOT_FOUND: '审批已结束或已过期',
  SESSION_NOT_FOUND: '会话不存在，可能已过期',
  STATE_NOT_FOUND: '未找到此键',
}

export class RequestError extends Error {
  constructor(
    public code: string,
    detail?: string,
  ) {
    super([hints[code] || detail, code].filter(Boolean).join(' · '))
  }
}

export function errorText(error: unknown) {
  if (error instanceof TypeError) return '连接中断，请检查本机 Daemon 是否运行'
  if (error instanceof Error && error.name === 'TimeoutError') return '请求超时，请刷新核对当前状态'
  if (error instanceof SyntaxError) return 'JSON 格式有误，请检查引号和括号'
  return error instanceof Error ? error.message : String(error)
}

interface Options {
  admin?: boolean
  hub?: boolean
  method?: 'POST' | 'PUT' | 'PATCH' | 'DELETE'
  body?: unknown
}

export class Client {
  constructor(
    public token: string,
    public admin: string,
  ) {}

  private headers(privileged = false) {
    return { Authorization: 'Bearer ' + (privileged ? this.admin : this.token) }
  }

  hub<T>(path: string, options: Omit<Options, 'hub'> = {}) {
    return this.request<T>(path, { ...options, hub: true })
  }

  async request<T>(path: string, { admin, hub, method, body }: Options = {}): Promise<T> {
    const response = await fetch((hub ? '/hub' : '') + '/v1/' + path, {
      headers: { ...this.headers(admin), ...(body !== undefined && { 'Content-Type': 'application/json' }) },
      method: method || (body === undefined ? 'GET' : 'POST'),
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(path.startsWith("coordinator/") ? 105000 : 15000),
      cache: 'no-store',
      redirect: 'error',
    })
    if (response.status === 204) return undefined as T
    const data = await response.json().catch(() => {
      throw new Error('服务响应异常 · HTTP ' + response.status)
    })
    if (!response.ok) {
      const detail = Array.isArray(data.detail)
        ? data.detail.map((v: { msg: string }) => v.msg).join(' / ')
        : data.detail
      throw new RequestError(data.code || 'HTTP ' + response.status, detail)
    }
    return data
  }

  async artifact(runId: string, aid: string) {
    const response = await fetch('/hub/v1/runs/' + id(runId) + '/artifacts/' + id(aid), {
      headers: this.headers(),
      redirect: 'error',
      cache: 'no-store',
      signal: AbortSignal.timeout(30000),
    })
    if (!response.ok) throw new Error(response.status === 410 ? '产物已失效' : '下载失败 · HTTP ' + response.status)
    return response.blob()
  }

  async acp<T>(method: string, params: object = {}): Promise<T> {
    const body = { jsonrpc: '2.0', id: Date.now(), method: 'session/' + method, params }
    const data = await this.request<{ result: T; error?: { message: string; data?: { code?: string } } }>('acp', {
      body,
    })
    if (data.error) throw new RequestError(data.error.data?.code || 'ACP', data.error.message)
    return data.result
  }

  // Native EventSource cannot carry Authorization. Retain the event id for reconnects.
  subscribe(hub: boolean, receive: (event: Event) => void, status: (online: boolean) => void, path = 'events/stream') {
    const controller = new AbortController()
    let lastId = ''
    let retry = 600
    let timer: ReturnType<typeof setTimeout>
    async function listen(client: Client) {
      try {
        const response = await fetch((hub ? '/hub' : '') + '/v1/' + path, {
          headers: { ...client.headers(), Accept: 'text/event-stream', ...(lastId && { 'Last-Event-ID': lastId }) },
          signal: controller.signal,
          cache: 'no-store',
          redirect: 'error',
        })
        if (!response.ok || !response.body) throw new Error('SSE')
        status(true)
        retry = 600
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader()
        let pending = ''
        for (;;) {
          const { done, value } = await reader.read()
          if (done) break
          pending += value
          const records = pending.split(/\r?\n\r?\n/)
          pending = records.pop() || ''
          for (const record of records) {
            const lines = record.split(/\r?\n/)
            const data = lines
              .filter((line) => line.startsWith('data:'))
              .map((line) => line.slice(5))
              .join('\n')
            const cursor = lines.find((line) => line.startsWith('id:'))
            if (cursor) lastId = cursor.slice(3).trim()
            if (!data) continue
            try {
              receive(JSON.parse(data))
            } catch {
              /* A malformed event must not stop the next one. */
            }
          }
        }
      } catch {
        // A snapshot on reconnect repairs changes that fell outside the server replay window.
      }
      if (!controller.signal.aborted) {
        status(false)
        timer = setTimeout(() => listen(client), retry)
        retry = Math.min(retry * 2, 8000)
      }
    }
    void listen(this)
    return () => {
      controller.abort()
      clearTimeout(timer)
    }
  }
}
