import { useEffect, useRef, useState } from 'react'
import { errorText, type Client } from './api'

export interface Workspace {
  id: string
  title: string
  kind: string
  example: string
  sample?: Record<string, unknown>
}
export interface Step {
  step_id: string
  kind: string
  needs: string[]
  state: string
  node?: string
  task_id?: string
  result?: unknown
  reason?: string
  attempt?: number
  system?: boolean
  label?: string
  reused?: boolean
}
export interface RunEvent {
  seq: number
  ts: number
  kind: string
  step_id?: string
  body?: Record<string, unknown>
}
export interface Run {
  schema_version?: 1
  run_id: string
  workspace_id: string
  goal: string
  priority: number
  state: string
  version: number
  created_at: number
  ended_at?: number
  deadline: number
  budget: { model_calls: number; tool_calls: number; wall_s: number }
  used: { model_calls: number; tool_calls: number }
  steps: Step[]
  events: RunEvent[]
  artifacts: { aid: string; sha256: string; size: number }[]
  approval?: { approval_id: string; diff: string; target: string; sha256: string; expires_at: number }
  error?: string
}
export const stage: Record<string, string> = {
  inspect: '检查输入',
  reproduce: '远程复现',
  compute: '分片计算',
  draft: '生成草稿',
  review: '独立复核',
  publish: '发布产物',
  verify: '验证结果',
  summarize: '汇总报告',
  merge: '合并结果',
  plan: '生成计划',
}
export const states: Record<string, string> = {
  preview: '待确认', needs_input: '待补充', wait_approval: '待审批', expired: '已过期', cancelled: '已取消', reused: '已复用', validating: '校验中', received: '已接收',
  planning: '规划中',
  running: '执行中',
  verifying: '验证中',
  succeeded: '成功',
  waiting_input: '等待补充',
  waiting_approval: '待审批',
  paused: '已暂停',
  reconciling: '核对中',
  failed: '失败',
  canceled: '已取消',
  timed_out: '已超时',
  pending: '等待依赖',
  ready: '就绪',
  queued: '排队中',
  passed: '通过',
  blocked: '受阻',
  uncertain: '待核查',
  completed: '完成',
  rejected: '已拒绝',
}
export const isFinal = (r: {state:string}) =>
  ['failed', 'canceled', 'succeeded', 'timed_out', 'completed', 'rejected', 'expired','cancelled'].includes(r.state)
export const duration = (seconds: number) =>
  seconds < 1 ? Math.round(1000 * seconds) + ' ms' : seconds.toFixed(1) + ' s'
export const runLink = (rid: string) => '#runs/' + encodeURIComponent(rid)
export const queueLink = (rid = '', tid = '') => '#dispatch?' + new URLSearchParams({ run: rid, task: tid })
export const go = (path: string) => {
  location.hash = path
}

// Refresh after notifications without overlapping requests. Polling also repairs lost SSE cursors.
export function useResource<T>(client: Client, path: string, interval: number, enabled: boolean, stream = false) {
  const [data, setData] = useState<T>()
  const [timestamp, stamp] = useState(0)
  const [error, setError] = useState('')
  const reload = useRef(() => {})
  useEffect(() => {
    if (!enabled) return
    let timer: ReturnType<typeof setTimeout>
    let fetching = false,
      stale = false,
      closed = false,
      cursor = 0
    async function get() {
      if (closed) return
      if (fetching) {
        stale = true
        return
      }
      fetching = true
      try {
        const snapshot = await client.request<T>(path, { hub: true })
        if (!closed) {
          setData(snapshot)
          stamp(Date.now() / 1000)
          setError('')
        }
      } catch (e) {
        if (!closed) setError(errorText(e))
      } finally {
        fetching = false
        if (!closed) {
          clearTimeout(timer)
          timer = setTimeout(get, stale ? 80 : interval)
          stale = false
        }
      }
    }
    reload.current = get
    void get()
    const stop =
      stream &&
      client.subscribe(
        true,
        (event) => {
          if (event.seq && event.seq <= cursor) return
          cursor = event.seq || cursor
          void get()
        },
        (connected) => {
          if (connected) void get()
        },
        path + '/events',
      )
    return () => {
      closed = true
      clearTimeout(timer)
      if (stop) stop()
    }
  }, [client, path, interval, enabled, stream])
  return { data, timestamp, error, refresh: () => reload.current() }
}

export function download(blob: Blob, name: string) {
  const a = document.createElement('a')
  const url = URL.createObjectURL(blob)
  a.href = url
  a.download = name
  a.click()
  setTimeout(() => URL.revokeObjectURL(url), 30000)
}
