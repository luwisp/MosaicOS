import { states, type RunEvent } from './runs'

export const assetKinds = { numbers:'整数数组', orders:'订单', text:'文本', source:'Python 源码', tests:'测试样例' }
export type AssetKind = keyof typeof assetKinds
export interface Asset {
  asset_id: string
  kind: AssetKind
  name: string
  size: number
  version: number
  sha256: string
  locations: string[]
  transfer: boolean
}
export interface Capabilities {planner:string; tools:{name:string;available?:boolean}[]}
export interface GoalStep {
  id:string
  tool:string
  in?:Record<string,string|string[]>
  args?:Record<string,unknown>
  needs:string[]
  system:boolean
  state:string
  nodes?:string[]
  node?:string
  host?:string
  executor?:string
  decision_id?:string|number
  decision?: Decision
  ready_at?:number
  dispatched_at?:number
  started_at?:number
  ended_at?:number
  sha256?:string
  reason?:string
  wait_history?:{at:number;reason:string;decision_id:string}[]
  reused?:boolean
  output?: unknown
}
export interface Revision {
  plan_rev:number
  goal:string
  steps:GoalStep[]
  assets?:Asset[]
  asset_ids?:string[]
}
export interface GoalRun extends Revision {
  run_id:string
  schema_version:2
  workspace_id:'goal'
  state:string
  version:number
  created_at:number
  ended_at?:number
  asset_ids:string[]
  mode:string
  planner?:string
  publish?:string
  answer?:unknown
  revisions:Revision[]
  approval?:{approval_id:string;target:string;sha256:string;diff:string;expires_at?:number}
  error?:{code:string;message:string}
  artifacts:{name:string;sha256:string;size?:number}[]
  usage:{model_calls:number;tool_calls:number;output_tokens:number}
  events:RunEvent[]
  decisions?:Decision[]
  budget?:{model_calls:number;tool_calls:number}
  proposal?:unknown
  plan_hash?:string
  memory?:unknown
}
export interface Decision {
  decision_id:string|number
  step_id?:string
  reason?:string
  candidates?:{node:string; host_id?:string; reason?:string; cost_ms?:number}[]
  type?:string
  wait_ms?:number
  base?:number
  effective?:number
  urgency?:number
  plan_rev?:number
  protected?:boolean
  snapshot?:{grantable?:{cpu_m:number;mem_mib:number};host_id?:string;snapshot_id?:string}
}
export const toolNames:Record<string,string> = {
  'read.shard':'读取分片','read.source':'读取源文件','read.tests':'读取测试样例',
  'numbers.partial':'分片统计','numbers.reduce':'合并统计',
  'orders.latest':'按最新版本去重','orders.duplicates':'查找重复单号','orders.totals':'汇总地区收入','orders.refunds':'列出退款单号',
  'text.count':'统计分片词频','text.merge':'合并完整词频','text.top':'提取高频词',
  'code.inspect':'检查函数','code.reproduce':'复现错误','code.patch':'生成补丁','code.check':'运行公开测试','code.review':'审查补丁',
  'report.compose':'组装报告','answer':'返回答案','artifact.prepare':'准备文件','publish.new':'共享新建',
  'verify.data':'独立复核数据','verify.code':'独立复测函数',gate:'请求批准',commit:'写入新文件',readback:'回读校验',
}
export const stepName = (s:GoalStep) => toolNames[s.tool] || s.tool
export function stepLabel(s:GoalStep,revision:Revision) {
  const input=revision.assets?.find(a=>'asset:'+a.asset_id===s.in?.src)
  return input?'读取'+input.name.replace(/\.[^.]+$/,''):stepName(s)
}
export const reasons:Record<string,string>={
  SAMPLE_STALE:'资源样本已过期',SAMPLE_UNKNOWN:'等待资源上报',NODE_OFFLINE:'节点离线',
  NODE_LIMIT:'节点并发已满',INSTANCE_BUSY:'执行实例忙',GATEWAY_BUSY:'模型并发已满',
  INSUFFICIENT_CPU_M:'可用 CPU 不足',INSUFFICIENT_MEM_MIB:'可用内存不足',TARGET_LOCK:'目标正被占用',
  APPROVAL:'等待管理员批准', BRANCH_LIMIT:'并行分支已满',DEVELOPMENT_LIMIT:'开发主机并发受限',
  MIN_COST:'在可用节点中预计完成成本最低',DATA_LOCATION:'不满足数据或位置限制', GATEWAY:'使用模型网关',
  STATIC_ROTATION:'按固定次序分配',PROTECTED_CAPACITY:'为久候任务预留容量',TOOL_VERSION:'工具版本不可用',
  RECONCILING:'等待核对未确认租约',RESOURCE_TOO_LARGE:'可用容量不足以执行',
}
export const explain=(code:string)=>reasons[code]||code
export function nextAction(state:string) {
  switch(state) {
    case 'needs_input': case 'waiting_input': return '补充输入'
    case 'preview': return '确认计划'
    case 'paused': return '继续执行'
    case 'wait_approval': case 'waiting_approval': return '查看审批'
    case 'completed': case 'succeeded': return '查看结果'
    case 'failed': case 'rejected': case 'expired': case 'timed_out': return '查看原因'
    default: return '查看执行图'
  }
}
export function progress(run:GoalRun) {
  const steps=run.steps ?? []
  const active=steps.filter(s=>s.state==='running')
  if(run.state==='running' && active.length) return (active.length>1?'并行执行 · ':'')+active.map(stepName).join('、')
  const blocked=steps.find(s=>s.reason && ['ready','queued','blocked'].includes(s.state))
  if(blocked && run.state==='running') return stepName(blocked)+' · '+(blocked.nodes?.join(' / ')||'')+' '+explain(blocked.reason!)
  return states[run.state] || run.state
}
export const newKey = () => Array.from(crypto.getRandomValues(new Uint8Array(16)), (v) => v.toString(16).padStart(2, '0')).join('')
export const assetSize = (n:number) => n < 1024 ? n + ' B' : (n/1024).toFixed(1)+' KiB'
