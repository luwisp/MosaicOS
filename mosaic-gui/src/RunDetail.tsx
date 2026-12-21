import { useEffect, useState } from 'react'
import {
  ArrowLeft,
  ArrowRight,
  Check,
  DownloadSimple,
  FlowArrow,
  Pause,
  Play,
  Queue,
  Stop,
  X,
} from '@phosphor-icons/react'
import type { GoalRun } from './goals'
import { GoalDetail } from './GoalDetail'
import { clock, dateTime, id, pretty } from './api'
import type { Cluster } from './cluster'
import { CopyId, Empty, ErrorLine, Modal, useAction } from './ui'
import { DataView } from './StructuredData'
import { SmartContent } from './Markdown'
import { PlanGraph, Status } from './PlanGraph'
import { type Run, type RunEvent, stage, download, duration, go, isFinal, queueLink, useResource } from './runs'

const labels: Record<string, string> = {
  received:'收到目标', compiled:'完成编译',preview:'等待确认', action:'更新任务',execution_started:'开始执行',
  ready:'步骤就绪', reserved:'预留资源', started:'启动执行器',step_completed:'完成步骤',step_failed:'步骤失败',
  blocked:'等待资源',retry:'重新尝试',model_requested:'请求模型',model_returned:'收到模型响应',needs_input:'需要补充输入',
  reused:'复用已验证输出', recovery_required:'等待恢复',
  run_created: '创建任务',
  plan_created: '生成计划',
  memory_selected: '检索项目记忆',
  step_ready: '步骤就绪',
  placement_selected: '选择执行节点',
  enqueued: '进入队列',
  dispatched: '派发任务',
  approval_requested: '提出审批',
  approval_decided: '完成审批',
  effect_committed: '发布已落盘',
  checkpoint_saved: '保存断点',
  reconciled: '完成核对',
  verified: '验证结果',
  run_closed: '结束任务',
  step_passed: '步骤通过',
  step_finished: '步骤结束',
}

export function Events({ events }: { events: RunEvent[] }) {
  const [step, setStep] = useState('')
  const filtered = events.filter((e) => !step || e.step_id === step)
  return (
    <section className="run-events">
      <div className="row wrap spread">
        <h2>
          执行时间线 <em>{filtered.length}</em>
        </h2>
        <select value={step} onChange={(e) => setStep(e.target.value)} aria-label="按步骤筛选事件">
          <option value="">全部步骤</option>
          {Array.from(new Set(events.map((e) => e.step_id).filter(Boolean))).map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
      </div>
      <div className="timeline">
        {[...filtered].reverse().map((e) => (
          <details key={e.seq} data-seq={e.seq}>
            <summary>
              <time>{clock(e.ts)}</time> <b>{labels[e.kind] || e.kind}</b> <small>{e.step_id}</small>
            </summary>
            <DataView data={e.body ?? e} compact allowRaw />
          </details>
        ))}
        {!filtered.length && <Empty>暂无匹配事件</Empty>}
      </div>
    </section>
  )
}

export function Replay({ run, close }: { run: Run; close: () => void }) {
  const [position, setPosition] = useState(1)
  const [playing, setPlaying] = useState(false)
  useEffect(() => {
    if (!playing) return
    if (position >= run.events.length) {
      setPlaying(false)
      return
    }
    const timer = setTimeout(() => setPosition((n) => n + 1), 700)
    return () => clearTimeout(timer)
  }, [position, playing, run])
  const event = run.events[position - 1]
  return (
    <main className="page stack run-page">
      <div className="row spread wrap">
        <button className="text" onClick={close}>
          <ArrowLeft />
          返回工作台
        </button>
        <strong>回放 · {dateTime(run.events[0].ts)}</strong>
      </div>
      <h1>{run.goal}</h1>
      <div className="panel playback">
        <div className="row">
          <button
            className="primary"
            onClick={() => {
              if (position === run.events.length) setPosition(1)
              setPlaying(!playing)
            }}
          >
            {playing ? (
              <>
                <Pause />
                暂停
              </>
            ) : (
              <>
                <Play />
                播放
              </>
            )}
          </button>
          <input
            type="range"
            aria-label="回放位置"
            min="1"
            max={run.events.length}
            value={position}
            onChange={(e) => setPosition(+e.target.value)}
          />
          <span>
            {position} / {run.events.length}
          </span>
        </div>
        <h2>
          {labels[event.kind] || event.kind} <small>{event.step_id}</small>
        </h2>
        <DataView data={event.body} allowRaw />
        <Events events={run.events.slice(0, position)} />
      </div>
    </main>
  )
}

export function RunDetail({ cluster, rid }: { cluster: Cluster; rid: string }) {
  const path = 'runs/' + id(rid)
  const { linked, client } = cluster
  const [closed, setClosed] = useState(false)
  const { data: loaded, timestamp, error, refresh } = useResource<Run | GoalRun>(client, path, 2500, linked && !closed, true)
  const [picked, select] = useState('')
  const [cancel, confirm] = useState(false)
  const [now, tick] = useState(Date.now() / 1000)
  const action = useAction()
  useEffect(() => {
    if (!loaded) return
    if (isFinal(loaded)) {
      setClosed(true)
      return
    }
    const timer = setInterval(() => tick(Date.now() / 1000), 500)
    return () => clearInterval(timer)
  }, [loaded])
  if(loaded?.schema_version===2) return <GoalDetail run={loaded} cluster={cluster} refresh={refresh} error={error} timestamp={timestamp} now={now}/>
  const run=loaded
  const steps = run?.steps || []
  const current =
    steps.find((s) => s.step_id === picked) ||
    steps.find((s) => ['running', 'failed', 'blocked', 'uncertain'].includes(s.state)) ||
    [...steps].reverse().find((s) => s.state === 'passed') ||
    steps[0]
  function post(op: string, body: object) {
    void action.run(async () => {
      try {
        await client.request(path + '/' + op, { hub: true, admin: true, body })
      } finally {
        confirm(false)
        refresh()
      }
    })
  }
  const approval = run?.state === 'waiting_approval' ? run.approval : undefined
  const remaining = approval ? Math.max(0, Math.ceil(approval.expires_at - now)) : 0
  const disabled = !linked || action.busy || !client.admin || closed
  return (
    <main className="page stack run-page">
      <div className="row wrap spread">
        <button className="text" onClick={() => go('runs')}>
          <ArrowLeft />
          任务工作台
        </button>
        <CopyId value={rid} />
        {run && (
          <div className="row wrap">
            <button className="outline" onClick={() => go(queueLink(rid))}>
              <Queue />
              查看调度
            </button>
            <button
              className="outline"
              disabled={!run.events.length}
              onClick={() => download(new Blob([pretty(run)], { type: 'application/json' }), rid + '.json')}
            >
              <DownloadSimple />
              导出回放
            </button>
            {run.state === 'paused' && (
              <button
                className="primary"
                disabled={disabled}
                onClick={() => post('resume', { expected_version: run.version })}
              >
                <Play />
                继续执行
              </button>
            )}
            {!isFinal(run) && (
              <button className="outline reject" disabled={disabled} onClick={() => confirm(true)}>
                <Stop />
                取消任务
              </button>
            )}
          </div>
        )}
      </div>
      <ErrorLine text={action.error || error || run?.error || ''} />
      {!linked && timestamp > 0 && <small>缓存于 {dateTime(timestamp)}</small>}
      {!run && !error && <Empty>{linked ? '正在加载执行计划' : '等待 Core 连接'}</Empty>}
      {run && (
        <>
          <div className="row wrap run-title">
            <Status value={run.state} />
            <h1>{run.goal}</h1>
          </div>
          <div className="row wrap run-overview">
            <b>{run.workspace_id}</b>
            <span>P{run.priority}</span>
            <time>{dateTime(run.created_at)}</time>
            <span>
              耗时 {duration(Math.max(0, (run.ended_at || now) - run.created_at))} / {run.budget.wall_s} s
            </span>
            <span>
              模型 {run.used.model_calls} / {run.budget.model_calls}
            </span>
            <span>
              工具 {run.used.tool_calls} / {run.budget.tool_calls}
            </span>
          </div>
          {approval && (
            <section className="panel run-approval">
              <div className="row wrap spread">
                <h2>批准发布至 {approval.target}</h2>
                <b className="orange">{remaining ? '剩余 ' + remaining + ' 秒' : '已过期'}</b>
              </div>
              <pre>{approval.diff}</pre>
              <div className="row wrap spread">
                <CopyId value={approval.sha256} label={'SHA-256 · ' + approval.sha256.slice(0, 16) + '…'} />
                {client.admin ? (
                  <div className="row">
                    {[false, true].map((ok) => (
                      <button
                        key={String(ok)}
                        className={ok ? 'primary' : 'outline reject'}
                        disabled={disabled || !remaining}
                        onClick={() => post('decision', { approval_id: approval.approval_id, approve: ok })}
                      >
                        {ok ? (
                          <>
                            <Check />
                            批准发布
                          </>
                        ) : (
                          <>
                            <X />
                            拒绝发布
                          </>
                        )}
                      </button>
                    ))}
                  </div>
                ) : (
                  <small>等待管理员确认</small>
                )}
              </div>
            </section>
          )}
          <div className="panel run-inspector">
            <section>
              <div className="row spread wrap">
                <h2>
                  <FlowArrow />
                  执行计划
                </h2>
                <small>
                  {steps.filter((s) => s.state === 'passed').length} / {steps.length} 通过
                </small>
              </div>
              <PlanGraph steps={steps} selected={current} select={select} />
            </section>
            <Events events={run.events} />
            <section>
              <div className="row spread wrap">
                <h2>步骤详情</h2>
                {picked && (
                  <button className="text" onClick={() => select('')}>
                    跟随执行
                  </button>
                )}
              </div>
              {current ? (
                <div className="step-evidence">
                  <div className="row spread wrap">
                    <strong>{stage[current.kind] || current.kind}</strong>
                    <Status value={current.state} />
                  </div>
                  <dl className="fields">
                    <dt>标识</dt>
                    <dd>{current.step_id}</dd>
                    <dt>节点</dt>
                    <dd>{current.node || '待分配'}</dd>
                    <dt>依赖</dt>
                    <dd>{current.needs.join('、') || '无'}</dd>
                    <dt>尝试</dt>
                    <dd>{current.attempt ?? 0}</dd>
                    {current.reason && (
                      <>
                        <dt>原因</dt>
                        <dd>{current.reason}</dd>
                      </>
                    )}
                  </dl>
                  {current.task_id && (
                    <button className="text" onClick={() => go(queueLink(rid, current.task_id))}>
                      查看步骤派发 <ArrowRight />
                    </button>
                  )}
                  {current.result != null && (
                    <>
                      <h4>执行结果</h4>
                      <SmartContent content={current.result} compact allowRaw />
                    </>
                  )}
                  <details>
                    <summary>完整步骤记录</summary>
                    <DataView data={current} compact allowRaw />
                  </details>
                </div>
              ) : (
                <Empty>等待规划</Empty>
              )}
            </section>
          </div>
          {run.artifacts.length > 0 && (
            <section className="panel run-artifacts">
              <h2>交付产物</h2>
              {run.artifacts.map((a) => (
                <div className="row wrap spread" key={a.aid}>
                  <strong>{a.aid}</strong>
                  <CopyId value={a.sha256} label={a.sha256.slice(0, 18) + '…'} />
                  <small>{a.size} B</small>
                  <button
                    className="outline"
                    disabled={!linked || action.busy}
                    onClick={() =>
                      void action.run(async () => {
                        const blob = await client.artifact(rid, a.aid)
                        if (crypto.subtle) {
                          const hash = await crypto.subtle.digest('SHA-256', await blob.arrayBuffer())
                          if (
                            Array.from(new Uint8Array(hash), (v) => v.toString(16).padStart(2, '0')).join('') !==
                            a.sha256
                          )
                            throw new Error('产物摘要不符，下载已停止')
                        }
                        download(blob, a.aid)
                      })
                    }
                  >
                    <DownloadSimple />
                    下载
                  </button>
                </div>
              ))}
            </section>
          )}
          {cancel && (
            <Modal title="取消任务" close={() => confirm(false)}>
              <p>停止所有待执行和在途步骤。已发布的文件会保留。</p>
              <div className="actions">
                <button className="outline" onClick={() => confirm(false)}>
                  返回
                </button>
                <button
                  className="danger"
                  disabled={disabled}
                  onClick={() => post('cancel', { expected_version: run.version })}
                >
                  确认取消
                </button>
              </div>
            </Modal>
          )}
        </>
      )}
    </main>
  )
}
