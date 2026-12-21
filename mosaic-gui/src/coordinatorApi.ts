import { id, type Client } from './api'

export type Mode = 'fast' | 'plan'
interface RunInfo {
  run_id: string
  prompt: string
  mode: Mode
  status: 'awaiting_confirm' | 'running' | 'needs_attention' | 'completed' | 'failed' | 'canceled'
  created_at: number
  updated_at: number
}
export interface RunSummary extends RunInfo {
  step_count: number
  completed_steps: number
}
export interface Message {
  id: string
  role: 'user' | 'coordinator' | 'system' | 'alert'
  content: string
  created_at: number
  meta?: Record<string, unknown>
}
export interface SubMessage extends Omit<Message, 'role'> {
  role: Message['role'] | 'agent' | 'tool'
}
interface Capacity {
  cpu_m: number
  mem_mib: number
  gpu_mib: number
}
export interface CoordinatorStep {
  step_id: string
  title: string
  instruction: string
  required_capabilities: string[]
  weight: 'light' | 'medium' | 'heavy'
  resources: Capacity
  depends_on: string[]
  status: 'pending' | 'running' | 'waiting_approval' | 'completed' | 'failed' | 'canceled'
  assigned_node?: string | null
  assigned_agent?: string | null
  assigned_agent_name?: string | null
  placement_reason?: string
  session_id?: string | null
  task_id?: string | null
  output?: string
  lease?: { lease_id: string; host_id: string; wait_ms: number; effective: number } | null
  correction?: string | null
  handoff?: {
    summary: string
    artifacts: unknown[]
    handoff_data: Record<string, unknown>
    source: 'mcp' | 'kernel_fallback' | 'user_sync'
    at: number
  } | null
  error?: string | null
  sub_messages: SubMessage[]
  started_at?: number | null
  finished_at?: number | null
}
export interface CoordinatorRun extends RunInfo {
  planner?: string
  analysis: string
  messages: Message[]
  steps: CoordinatorStep[]
}
export type AgentKind = 'dsh' | 'opencode' | 'claude'
export interface AgentSpecInput {
  name: string
  kind: AgentKind
  tags?: string[]
  description?: string
  model?: string
  base_url?: string
  env_allowlist?: string[]
  api_key_env?: string
  system_prompt?: string
  workdir?: string
}
export type AgentUpdateInput = Omit<Partial<AgentSpecInput>, 'name'>
export interface AgentResource {
  unavailable_reason?: string | null
  name: string
  uri: string
  instance_id: string
  kind: string
  state: string
  tags: string[]
  description?: string
  spec?: Partial<AgentSpecInput>
  card: unknown
  session_count: number
  sessions: Array<{
    session_id: string
    run_id: string | null
    step_id: string | null
    step_title: string | null
    state: string
    latest_task_id: string | null
    updated_at: number
    preview: string
  }>
}
export interface ServerResource {
  node: string
  online: boolean
  lease_remaining?: number | null
  active_tasks: number
  instances: number
  resources: Capacity & {
    free_cpu_m: number | null
    cpu_used_pct: number | null
    free_mem_mib: number | null
    mem_used_pct: number | null
    free_gpu_mib: number | null
    gpu_used_pct: number | null
    gpu_name: string | null
    gpu_util_pct: number | null
    disk_mib: number | null
    sample_age_s: number | null
  }
  agents: AgentResource[]
}
export interface ResourceSnapshot {
  planner_harness?: string | null
  planner_model?: string | null
  agent_models: number
  updated_at: number
  server_count: number
  online_servers: number
  agent_count: number
  servers: ServerResource[]
}
interface StepPatch {
  step_id: string
  title?: string
  instruction?: string
  assigned_agent?: string
}
const base = 'coordinator/runs'
export function coordinator(client: Client, runId = '') {
  const path = base + '/' + id(runId)
  const post = (url: string, body: object = {}) => client.hub<CoordinatorRun>(url, { method: 'POST', body })
  const stepPath = (sid: string) => path + '/steps/' + id(sid)
  return {
    list: () => client.hub<{ runs: RunSummary[] }>(base),
    create: (prompt: string, force_mode?: Mode) => post(base, { prompt, force_mode }),
    get: () => client.hub<CoordinatorRun>(path),
    confirm: (steps?: StepPatch[]) => post(path + '/confirm', { steps }),
    cancel: () => post(path + '/cancel'),
    message: (text: string) => post(path + '/message', { text }),
    direct: (sid: string, text: string) => post(stepPath(sid) + '/message', { text }),
    resume: (sid: string, summary?: string) => post(stepPath(sid) + '/continue', { summary }),
    resources: () => client.hub<ResourceSnapshot>('coordinator/resources'),
    addAgent: (node: string, spec: AgentSpecInput) =>
      client.hub<AgentResource>('nodes/' + id(node) + '/agents', {
        admin: true,
        method: 'POST',
        body: spec,
      }),
    updateAgent: (node: string, name: string, patch: AgentUpdateInput) =>
      client.hub<AgentResource>('nodes/' + id(node) + '/agents/' + id(name), {
        admin: true,
        method: 'PATCH',
        body: patch,
      }),
    removeAgent: (node: string, name: string) =>
      client.hub<{ name: string; removed: boolean }>('nodes/' + id(node) + '/agents/' + id(name), {
        admin: true,
        method: 'DELETE',
      }),
    controlAgent: (node: string, name: string, action: 'suspend' | 'resume' | 'restart' | 'terminate') =>
      client.hub<unknown>('nodes/' + id(node) + '/agents/' + id(name) + '/' + action, {
        admin: true,
        method: 'POST',
      }),
  }
}
