import { useEffect, useRef } from 'react'
import { type Step, stage, states } from './runs'
import { Empty } from './ui'

export function Status({ value }: { value: string }) {
  const tone = ['passed', 'succeeded', 'completed', 'reused'].includes(value)
    ? 'ok'
    : ['failed', 'timed_out', 'rejected', 'expired'].includes(value)
      ? 'bad'
      : [
            'queued', 'blocked', 'preview', 'needs_input', 'wait_approval',
            'verifying',
            'planning',
            'running',
            'paused',
            'waiting_approval',
            'uncertain',
            'reconciling',
          ].includes(value)
        ? 'attention'
        : ''
  return (
    <span className={'state ' + tone} title={value}>
      <i />
      {states[value] || value}
    </span>
  )
}

export function PlanGraph({
  steps,
  selected,
  select,
}: {
  steps: Step[]
  selected?: Step
  select: (id: string) => void
}) {
  const viewport = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const el = viewport.current?.querySelector<HTMLButtonElement>('[aria-pressed=true]')
    if (
      viewport.current &&
      el &&
      (el.offsetTop < viewport.current.scrollTop ||
        el.offsetTop + el.offsetHeight > viewport.current.clientHeight + viewport.current.scrollTop)
    ) {
      viewport.current.scrollTop = el.offsetTop - 25
    }
  }, [selected?.step_id])
  if (!steps.length) return <Empty>尚无执行计划</Empty>
  // Rank by longest dependency path, then align branches with their immediate inputs.
  const levels = new Map<string, number>()
  while (levels.size < steps.length) {
    const next = steps.filter((s) => !levels.has(s.step_id) && s.needs.every((n) => levels.has(n)))
    if (!next.length) return <div className="warning">计划存在循环或缺失依赖</div>
    next.forEach((s) => levels.set(s.step_id, Math.max(-1, ...s.needs.map((n) => levels.get(n)!)) + 1))
  }
  const positions = new Map<string, { x: number; y: number }>()
  let width = 0
  const count = Math.max(...levels.values()) + 1
  for (let rank = 0; rank < count; rank++) {
    const row = steps.filter((s) => levels.get(s.step_id) === rank)
    const center=(step:Step)=>step.needs.reduce((sum,key)=>sum+positions.get(key)!.x,0)/Math.max(1,step.needs.length)
    row.sort((a,b)=>center(a)-center(b))
    width = Math.max(width, row.length * 156)
    row.forEach((s, i) => positions.set(s.step_id, { x: 156 * (i - (row.length - 1) / 2), y: rank * 114 + 12 }))
  }
  const height = count * 114 - 12
  return (
    <div className="graph-viewport" ref={viewport}>
      <div className="plan-graph" style={{ width, height }}>
        <svg width={width} height={height} aria-hidden>
          {steps.flatMap((s) =>
            s.needs.map((id) => {
              const a = positions.get(id)!,
                b = positions.get(s.step_id)!
              const x = a.x + width / 2,
                y = a.y + 78,
                end = b.x + width / 2
              const direct = b.y - y < 114
              const via = x > width / 2 ? width - 3 : 3
              return (
                <path
                  key={JSON.stringify([id, s.step_id])}
                  className={s === selected || id === selected?.step_id ? 'highlight' : ''}
                  d={
                    `M${x} ${y} ` +
                    (direct
                      ? `C${x} ${y + 22} ${end} ${b.y - 22} ${end} ${b.y - 2}`
                      : `v14 H${via} V${b.y - 12} H${end} V${b.y - 2}`) +
                    ' m-4 -4 l4 4 4 -4'
                  }
                />
              )
            }),
          )}
        </svg>
        {steps.map((s) => {
          const pos = positions.get(s.step_id)!
          return (
            <button
              key={s.step_id}
              style={{ left: width / 2 + pos.x - 71, top: pos.y }}
              title={s.step_id}
              className={s.system?'policy-step':''}
              aria-pressed={selected === s}
              onClick={() => select(s.step_id)}
            >
              <strong className="ellipsis">{s.label || stage[s.kind] || s.kind}</strong>
              <small className="row spread">
                <span className="ellipsis">{[s.system?'系统':'',s.node].filter(Boolean).join(' · ') || '—'}</span>
                <Status value={s.reused?'reused':s.state} />
              </small>
            </button>
          )
        })}
      </div>
    </div>
  )
}
