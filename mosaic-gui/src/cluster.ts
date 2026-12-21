import { useCallback, useEffect, useRef, useState } from 'react'
import {
  type Agent,
  type Approval,
  type Client,
  type Event,
  type Hub,
  type Local,
  type NodeStatus,
  type Task,
  errorText,
} from './api'

interface Live {
  stdout?: string
  stderr?: string
  step?: number
  calls?: Event[]
}

type SessionList = { sessions: { sessionId: string; _meta: Agent }[] }
const newestFirst = (a: Task, b: Task) => (b.enqueued_at || b.started_at || 0) - (a.enqueued_at || a.started_at || 0)

function merge<T extends { task_id: string }>(local: T[], global: T[]) {
  return Array.from(new Map([...local, ...global].map((row) => [row.task_id, row])).values())
}

export function useCluster(client: Client, initial: Local) {
  const [local, setLocal] = useState(initial)
  const [core, setCore] = useState<Hub>()
  const [failure, setFailure] = useState('')
  const [hubError, setHubError] = useState('')
  const [live, setLive] = useState<Record<string, Live>>({})
  const [prompts, setPrompts] = useState<Record<string, { task: Task; text: string }>>({})
  const [tasks, setTasks] = useState<Task[]>([])
  const [sessions, setSessions] = useState<Agent[]>([])
  const [approvals, setApprovals] = useState<Approval[]>([])
  const [drawer, setDrawer] = useState(false)
  const [refreshing, setRefreshing] = useState(false)
  const [localStream, setLocalStream] = useState(false)
  const [hubStream, setHubStream] = useState(false)
  const [stateRevision, setStateRevision] = useState(0)
  const [taskRevision, setTaskRevision] = useState(0)
  const [notice, setNotice] = useState('')
  const refreshRef = useRef<() => void>(() => {})
  const refresh = useCallback(() => refreshRef.current(), [])
  const online = local.state === 'CONNECTED'
  const linked = online && !hubError && !failure

  useEffect(() => {
    if (!notice) return
    const timer = setTimeout(() => setNotice(''), 2300)
    return () => clearTimeout(timer)
  }, [notice])

  useEffect(() => {
    let closed = false
    let busy = false
    let rerun = false
    let pending: ReturnType<typeof setTimeout> | undefined
    const seen = new Set<string>()

    async function reload() {
      if (closed) return
      if (busy) {
        rerun = true
        return
      }
      busy = true
      try {
        const local = await client.request<Local>('status')
        if (closed) return
        setLocal(local)
        const connected = local.state === 'CONNECTED'
        const approvals = (hub: boolean) =>
          client.admin ? client.request<Approval[]>('approvals', { hub, admin: true }) : Promise.resolve([])
        const remote = connected
          ? Promise.all([
              client.request<Hub>('status', { hub: true }),
              client.request<Task[]>('tasks', { hub: true }),
              approvals(true),
            ]).catch((error) => {
              if (!closed) setHubError(errorText(error))
              return null
            })
          : null
        const [ownTasks, ownApprovals, global, acp] = await Promise.all([
          client.request<Task[]>('tasks'),
          approvals(false),
          remote,
          client.acp<SessionList>('list').catch(() => null),
        ])
        if (closed) return
        if (global) {
          setCore(global[0])
          setHubError('')
        } else if (!connected) setHubError('')
        setFailure('')
        setSessions((acp?.sessions || []).map((session) => ({ ...session._meta, uri: session.sessionId })))
        const allTasks = merge(ownTasks, global?.[1] || []).sort(newestFirst)
        setTasks(allTasks)
        const allApprovals = merge(
          ownApprovals,
          (global?.[2] || []).map((req) => ({ ...req, hub: true })),
        )
        if (allApprovals.some((req) => !seen.has(req.approval_id || req.task_id))) setDrawer(true)
        seen.clear()
        allApprovals.forEach((req) => seen.add(req.approval_id || req.task_id))
        setApprovals(allApprovals)
        setLive((previous) => {
          const keys = new Set(allTasks.map((task) => task.task_id))
          return Object.fromEntries(Object.entries(previous).filter(([tid]) => keys.has(tid)))
        })
      } catch (error) {
        if (!closed) setFailure(errorText(error))
      } finally {
        busy = false
        if (!closed) setRefreshing(false)
        if (rerun) {
          rerun = false
          schedule()
        }
      }
    }

    function schedule() {
      if (closed || pending) return
      pending = setTimeout(() => {
        pending = undefined
        void reload()
      }, 130)
    }

    function receive(hub: boolean, event: Event) {
      if (closed) return
      const tid = event.task_id
      if (event.type === 'topology' && hub && event.nodes) {
        setCore((prev) => prev && { ...prev, nodes: event.nodes! })
        return
      }
      if (event.type === 'state_updated' || event.type.startsWith('trigger_')) setStateRevision((n) => n + 1)
      if (tid && ['output_delta', 'checkpoint', 'tool_call', 'tool_call_update', 'tool_notice'].includes(event.type)) {
        // Both streams can carry the same call. The Core owns c-* tasks.
        if (hub === tid.startsWith('l-')) return
        setLive((previous) => {
          const item = { ...previous[tid] }
          if (event.type === 'checkpoint') item.step = event.step
          else if (event.type.startsWith('tool_')) item.calls = [...(item.calls || []), event].slice(-40)
          else {
            const field = event.stream === 'stderr' ? 'stderr' : 'stdout'
            item[field] = ((item[field] || '') + (event.acp?.params?.update?.content?.text ?? event.text ?? '')).slice(
              -131072,
            )
          }
          return { ...previous, [tid]: item }
        })
        return
      }
      if (event.type === 'finished') setTaskRevision((n) => n + 1)
      if (
        [
          'finished',
          'network',
          'lease_expired',
          'admitted',
          'registered',
          'approval_needed',
          'approval_decided',
          'approval_revoked',
          'task_paused',
          'task_resumed',
          'agent_control',
          'reset',
        ].includes(event.type)
      )
        schedule()
    }

    refreshRef.current = () => {
      setRefreshing(true)
      setStateRevision((n) => n + 1)
      void reload()
    }
    const stop = client.subscribe(
      false,
      (event) => receive(false, event),
      (online) => {
        if (!closed) {
          setLocalStream(online)
          if (online) schedule()
        }
      },
    )
    const stopHub = online
      ? client.subscribe(
          true,
          (event) => receive(true, event),
          (online) => {
            if (!closed) {
              setHubStream(online)
              if (online) schedule()
            }
          },
        )
      : () => {}
    if (!online) setHubStream(false)
    void reload()
    const periodic = setInterval(reload, 7000)
    return () => {
      closed = true
      clearInterval(periodic)
      clearTimeout(pending)
      stop()
      stopHub()
    }
  }, [client, online])

  const hubNodes: NodeStatus[] = (core?.nodes || []).map((node) => ({
    ...node,
    online: linked && node.online,
    state: linked && node.online ? node.state || 'CONNECTED' : 'OFFLINE',
  }))
  const mine: NodeStatus = {
    ...hubNodes.find((n) => n.node === local.node),
    node: local.node,
    online: !failure,
    state: failure ? 'OFFLINE' : local.state,
    agents: local.agents,
  }
  const nodes = [mine, ...hubNodes.filter((n) => n.node !== mine.node)]
  return {
    client,
    local,
    core,
    nodes,
    linked,
    failure,
    hubError,
    tasks,
    live,
    sessions,
    approvals,
    drawer,
    streaming: localStream && (!online || hubStream),
    setDrawer,
    refresh,
    refreshing,
    stateRevision,
    taskRevision,
    notice,
    notify: setNotice,
    prompts,
    setPrompts,
  }
}

export type Cluster = ReturnType<typeof useCluster>
