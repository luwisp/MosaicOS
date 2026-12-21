import { useState, type ReactNode } from 'react'
import { Code, Rows } from '@phosphor-icons/react'
import { dateTime, pretty } from './api'

const LABELS: Record<string, string> = {
  id: '标识',
  task_id: '任务 ID',
  session_id: '会话 ID',
  run_id: '运行 ID',
  step_id: '步骤 ID',
  parent_id: '父任务',
  origin_task_id: '来源任务',
  approval_id: '审批 ID',
  decision_id: '决策 ID',
  lease_id: '租约 ID',
  state: '状态',
  status: '状态',
  kind: '类型',
  type: '类型',
  tool: '工具',
  node: '节点',
  host: '主机',
  host_id: '主机',
  executor: '执行器',
  source: '来源',
  target: '目标',
  actor: '操作者',
  priority: '优先级',
  initial_priority: '初始优先级',
  effective_priority: '有效优先级',
  effective: '有效优先级',
  base: '初始优先级',
  band: '入队层级',
  age_boost: '老化提升',
  penalty: '反馈惩罚',
  protected: '受保护',
  usage_ms: '累计耗时',
  wait_ms: '排队耗时',
  cost_ms: '耗时',
  duration_ms: '耗时',
  elapsed_ms: '耗时',
  ms: '时间点',
  aging_s: '老化周期',
  threshold_s: '降级阈值',
  timeout_ms: '超时',
  delay_ms: '延迟',
  interval_s: '触发周期',
  enqueued_at: '入队时间',
  dispatched_at: '派发时间',
  started_at: '开始时间',
  ended_at: '结束时间',
  created_at: '创建时间',
  updated_at: '更新时间',
  expires_at: '截止时间',
  ready_at: '就绪时间',
  next_run_at: '下次运行',
  ts: '时间',
  returncode: '退出码',
  exit_code: '退出码',
  stdout: '标准输出',
  stderr: '错误输出',
  output: '输出',
  result: '结果',
  error: '错误',
  reason: '原因',
  message: '消息',
  summary: '摘要',
  text: '内容',
  prompt: '提示词',
  goal: '目标',
  argv: '执行命令',
  args: '参数',
  params: '参数',
  payload: '载荷',
  policy: '调度策略',
  slot: '槽位',
  queue_seq: '队列序号',
  release_reason: '释放原因',
  candidates: '候选节点',
  snapshot: '资源快照',
  grantable: '可分配资源',
  reserved: '已预留',
  cpu_m: 'CPU',
  mem_mib: '内存',
  gpu_mib: 'GPU 显存',
  model_calls: '模型调用',
  tool_calls: '工具调用',
  output_tokens: '输出 Token',
  plan_hash: '计划哈希',
  plan_rev: '计划版本',
  proposal: '提案',
  sha256: 'SHA-256',
  sum: '合计',
  totals: '分类汇总',
  refunds: '退款项',
  top: '高频统计',
  count: '数量',
  unit: '单位',
  passed: '通过',
  ok: '正常',
  reused: '复用结果',
  version: '版本',
  ns: '命名空间',
  key: '键名',
  value: '值',
  level: '级别',
  hub: '集群审批',
  approve: '是否批准',
  outcome: '结果',
  optionId: '选项',
  steps: '步骤',
  needs: '依赖',
  depends_on: '依赖',
  in: '输入',
  attempt: '尝试次数',
  resumed_from: '恢复自第',
  executed_steps: '已执行步骤',
  truncated: '已截断',
  seq: '序号',
  body: '详情',
  detail: '明细',
  label: '标签',
  name: '名称',
  title: '标题',
  uri: '地址',
  pid: '进程 PID',
  restarts: '重启次数',
  ready: '就绪',
  system: '系统步骤',
  workspace_id: '工作区',
  planner: '规划器',
  mode: '模式',
  tags: '标签',
  model: '模型',
  description: '描述',
}

const OK_STATES = new Set(['RUNNING', 'CONNECTED', 'completed', 'succeeded', 'passed', 'COMMITTED', 'ok', 'allow_once'])
const BAD_STATES = new Set(['FAILED', 'failed', 'rejected', 'DENIED', 'error', 'OFFLINE', 'TERMINATED', 'reject_once'])
const WARN_STATES = new Set([
  'WAITING_APPROVAL',
  'wait_approval',
  'waiting_approval',
  'input-required',
  'SUSPENDED',
  'paused',
  'blocked',
  'pending',
  'working',
  'running',
  'awaiting_confirm',
  'needs_attention',
])

export function formatLabel(key: string): string {
  return LABELS[key] || key.replace(/_/g, ' ')
}

export function formatCommand(argv: string[]): string {
  return argv
    .map((part) => (/[\s"'$`\\]/.test(part) || part === '' ? JSON.stringify(part) : part))
    .join(' ')
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v)
}

function isStringArray(v: unknown): v is string[] {
  return Array.isArray(v) && v.length > 0 && v.every((item) => typeof item === 'string')
}

function formatNumber(key: string, num: number): string {
  if ((key === 'ts' || key.endsWith('_at')) && num > 1_000_000_000) {
    return dateTime(num)
  }
  if (key === 'cpu_m') {
    return `${num}m (${(num / 1000).toFixed(num % 1000 === 0 ? 0 : 1)} 核)`
  }
  if (key.endsWith('_mib')) {
    return num >= 1024 ? `${(num / 1024).toFixed(1)} GiB` : `${num} MiB`
  }
  if (key.endsWith('_bytes')) {
    if (num >= 1048576) return `${(num / 1048576).toFixed(1)} MiB`
    if (num >= 1024) return `${(num / 1024).toFixed(1)} KiB`
    return `${num} B`
  }
  if (key.endsWith('_ms') || key === 'ms') {
    return num >= 1000 ? `${(num / 1000).toFixed(2)} s` : `${Math.round(num)} ms`
  }
  if (key.endsWith('_s')) {
    return `${num} s`
  }
  if (key === 'priority' || key.endsWith('_priority') || key === 'base' || key === 'effective' || key === 'band') {
    return `P${num}`
  }
  return Number.isInteger(num) ? num.toLocaleString('zh-CN') : num.toLocaleString('zh-CN', { maximumFractionDigits: 3 })
}

function renderValue(key: string, value: unknown, depth: number, compact?: boolean): ReactNode {
  if (value === null || value === undefined || value === '') {
    return <span className="kv-empty">—</span>
  }
  if (typeof value === 'boolean') {
    return <span className={'kv-pill ' + (value ? 'ok' : 'muted')}>{value ? '是' : '否'}</span>
  }
  if (typeof value === 'number') {
    if ((key === 'returncode' || key === 'exit_code') && value !== 0) {
      return <span className="kv-pill bad">{value}</span>
    }
    if ((key === 'returncode' || key === 'exit_code') && value === 0) {
      return <span className="kv-pill ok">0</span>
    }
    return <span className="kv-num">{formatNumber(key, value)}</span>
  }
  if (typeof value === 'string') {
    if ((key === 'state' || key === 'status' || key === 'outcome' || key === 'optionId') && value.length < 32) {
      const tone = OK_STATES.has(value) ? 'ok' : BAD_STATES.has(value) ? 'bad' : WARN_STATES.has(value) ? 'warn' : ''
      return <span className={'kv-pill ' + tone}>{value}</span>
    }
    if (key === 'stdout' || key === 'stderr' || key === 'diff' || (value.includes('\n') && value.length > 80)) {
      return <pre className={'kv-code' + (key === 'stderr' ? ' bad' : '')}>{value}</pre>
    }
    if (key.endsWith('_id') || key === 'sha256' || key === 'plan_hash' || key === 'uri') {
      return <code className="kv-mono">{value}</code>
    }
    return <span className="kv-text">{value}</span>
  }
  if (Array.isArray(value)) {
    if (value.length === 0) return <span className="kv-empty">无</span>
    if (key === 'argv' && isStringArray(value)) {
      return <code className="kv-cmd">$ {formatCommand(value)}</code>
    }
    if (value.every((v) => typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean')) {
      return (
        <div className="kv-tags">
          {value.map((v, i) => (
            <span className="kv-tag" key={i}>
              {String(v)}
            </span>
          ))}
        </div>
      )
    }
    if (value.every((v) => Array.isArray(v) && v.length === 2 && typeof v[0] === 'string')) {
      return (
        <div className="kv-tags">
          {(value as [string, unknown][]).map(([k, v], i) => (
            <span className="kv-tag" key={i}>
              <b>{k}</b> {String(v)}
            </span>
          ))}
        </div>
      )
    }
    if (depth < 2 && value.every((v) => isPlainObject(v))) {
      const objs = value as Record<string, unknown>[]
      const keys = Array.from(new Set(objs.flatMap((o) => Object.keys(o)))).slice(0, 6)
      if (keys.length > 0 && keys.length <= 5 && objs.every((o) => keys.every((k) => !isPlainObject(o[k]) && !Array.isArray(o[k])))) {
        return (
          <div className="kv-table-wrap">
            <table className="kv-table">
              <thead>
                <tr>
                  {keys.map((k) => (
                    <th key={k}>{formatLabel(k)}</th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {objs.map((row, idx) => (
                  <tr key={idx}>
                    {keys.map((k) => (
                      <td key={k}>{renderValue(k, row[k], depth + 1, true)}</td>
                    ))}
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )
      }
      return (
        <div className="kv-list">
          {objs.map((item, idx) => (
            <div className="kv-card" key={idx}>
              <ObjectEntries data={item} depth={depth + 1} compact={compact} />
            </div>
          ))}
        </div>
      )
    }
    return (
      <div className="kv-list">
        {value.map((item, idx) => (
          <div className="kv-card" key={idx}>
            {renderValue('', item, depth + 1, compact)}
          </div>
        ))}
      </div>
    )
  }
  if (isPlainObject(value)) {
    const entries = Object.entries(value).filter(([, v]) => v !== undefined)
    if (entries.length === 0) return <span className="kv-empty">无</span>
    if (depth >= 3) {
      return <code className="kv-mono">{JSON.stringify(value)}</code>
    }
    return (
      <div className="kv-nested">
        <ObjectEntries data={value} depth={depth + 1} compact={compact} />
      </div>
    )
  }
  return <span className="kv-text">{String(value)}</span>
}

function ObjectEntries({
  data,
  depth,
  compact,
}: {
  data: Record<string, unknown>
  depth: number
  compact?: boolean
}) {
  const entries = Object.entries(data).filter(([, v]) => v !== undefined)
  if (!entries.length) return <span className="kv-empty">无</span>
  return (
    <dl className={'kv-grid' + (compact ? ' kv-compact' : '')}>
      {entries.map(([k, v]) => {
        const block =
          isPlainObject(v) ||
          (Array.isArray(v) && v.length > 0 && !v.every((item) => typeof item !== 'object' || item === null)) ||
          (typeof v === 'string' && (v.includes('\n') || v.length > 100))
        return (
          <div key={k} className={'kv-row' + (block ? ' kv-block' : '')}>
            <dt>{formatLabel(k)}</dt>
            <dd>{renderValue(k, v, depth, compact)}</dd>
          </div>
        )
      })}
    </dl>
  )
}

export function DataView({
  data,
  compact = false,
  allowRaw = false,
}: {
  data: unknown
  compact?: boolean
  allowRaw?: boolean
}) {
  const [raw, setRaw] = useState(false)

  if (data === null || data === undefined) {
    return <span className="kv-empty">—</span>
  }

  return (
    <div className={'kv-root' + (compact ? ' kv-root-compact' : '')}>
      {allowRaw && (
        <div className="kv-toolbar">
          <button type="button" className="kv-toggle" onClick={() => setRaw((v) => !v)}>
            {raw ? (
              <>
                <Rows size={13} /> 结构化视图
              </>
            ) : (
              <>
                <Code size={13} /> 原始 JSON
              </>
            )}
          </button>
        </div>
      )}
      {raw ? (
        <pre className="kv-raw">{pretty(data)}</pre>
      ) : isPlainObject(data) ? (
        <ObjectEntries data={data} depth={0} compact={compact} />
      ) : (
        renderValue('', data, 0, compact)
      )}
    </div>
  )
}
