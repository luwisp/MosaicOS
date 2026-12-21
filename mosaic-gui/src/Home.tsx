import {useRef,useState} from 'react'
import {ArrowsClockwise, Books, CaretRight, ClockCounterClockwise, MagnifyingGlass, PaperPlaneRight, SlidersHorizontal, UploadSimple, Eye, ShieldCheck} from '@phosphor-icons/react'
import {Status} from './PlanGraph'
import {dateTime} from './api'
import type {Cluster} from './cluster'
import {Empty, ErrorLine, useAction, Modal} from './ui'
import {type Run, type Workspace, states, go, isFinal, runLink, useResource} from './runs'
import {newKey, nextAction, progress, type Asset, type Capabilities, type GoalRun} from './goals'
import {Attachments,exampleFiles,sizeError} from './Assets'
import {Replay} from './RunDetail'
import {LegacyExample} from './Examples'
import {GoalDetail} from './GoalDetail'

const sampleGoal='合并订单，按最新版本去重，列出各地区收入、退款单号和留言词频前 2 名。生成可下载的 JSON 报告。'

export function Home({cluster}:{cluster:Cluster}) {
  const {client,nodes,linked}=cluster
  const workspaces=useResource<Workspace[]>(client,'workspaces',30000,linked)
  const history=useResource<(Run|GoalRun)[]>(client,'runs',2500,linked)
  const caps=useResource<Capabilities>(client,'capabilities',30000,linked)
  const [filter,setFilter]=useState('')
  const [query,setQuery]=useState('')
  const [replay,setReplay]=useState<Run|GoalRun>()
  const [examples,library]=useState(false)
  const [legacy,example]=useState('')
  const ws=workspaces.data?.find(w=>w.id===legacy)
  const [goal,setGoal]=useState('')
  const [files,setFiles]=useState<Asset[]>([])
  const [advanced,expand]=useState(false)
  const [priority,setPriority]=useState('')
  const [node,place]=useState('')
  const [deadline,setDeadline]=useState('')
  const [background,sendToBack]=useState(false)
  const [modelCalls,modelLimit]=useState('')
  const [toolCalls,toolLimit]=useState('')
  const [timeout,limit]=useState('')
  const [allowData,authorize]=useState(false)
  const [share,grant]=useState(false)
  const [publish,filename]=useState('')
  const request=useRef({fingerprint:'',key:''})
  const action=useAction()
  const viewer=!client.admin
  const disabled=viewer||action.busy||!linked
  const runs=history.data||[]
  const matched=runs.filter(r=>(filter==='active'?!isFinal(r):!filter||r.state===filter)&&[r.run_id,r.goal,r.workspace_id].some(v=>v?.toLowerCase().includes(query.trim().toLowerCase())))
  const submit=(mode:'auto'|'preview')=>action.run(async()=>{
    if(disabled||!goal.trim())return
    if(sizeError(files)) throw new Error(sizeError(files))
    if(share&&!publish.trim()) throw new Error('请填写共享新建文件名，或取消共享授权。')
    const budget={...(modelCalls&&{model_calls:+modelCalls}),...(toolCalls&&{tool_calls:+toolCalls}),...(timeout&&{timeout_s:+timeout})}
    const body={goal:goal.trim(),mode,asset_ids:files.map(a=>a.asset_id),
      ...(allowData&&{allow_model_data:true}),...(share&&{publish:publish.trim()}),
      ...(background&&{background:true}),...(priority&&{priority:+priority}),...(node&&{node}),
      ...(deadline&&{deadline:Math.floor(new Date(deadline).getTime()/1000)}),...(Object.keys(budget).length&&{budget})}
    const fingerprint=JSON.stringify(body)
    if(request.current.fingerprint!==fingerprint)request.current={fingerprint,key:newKey()}
    const run=await client.request<GoalRun>('goals',{hub:true,admin:true,body:{...body,request_id:request.current.key}})
    go(runLink(run.run_id))
  })
  const loadSample=()=>action.run(async()=>{
    const next:Asset[]=[]
    for(const data of exampleFiles){
      next.push(await client.request<Asset>('assets',{hub:true,admin:true,body:{...data,transfer:true}}))
    }
    setFiles(next);setGoal(sampleGoal);example('');library(false);grant(false);authorize(false)
    requestAnimationFrame(()=>document.getElementById('goal-input')?.focus())
  })
  if(replay) return replay.schema_version===2?<GoalDetail run={replay} close={()=>setReplay(undefined)} />:<Replay run={replay} close={()=>setReplay(undefined)}/>
  return <main className="page stack run-page goal-home">
    <div className="row spread wrap heading">
      <h1>{ws?'示例 · '+ws.title:'你希望完成什么？'}</h1>
      <div className="row wrap">
        {ws&&<button className="text" onClick={()=>example('')}>返回目标输入</button>}
        <button className="outline" onClick={()=>library(true)} disabled={action.busy}><Books/>示例库</button>
      </div>
    </div>
    <ErrorLine text={action.error||history.error||workspaces.error||caps.error}/>
    {examples&&<Modal title="示例库" close={()=>library(false)}>
      <section className="stack">
        <h3>组合任务</h3>
        <button className="outline sample-btn" onClick={loadSample} disabled={disabled}>导入两地订单和留言<CaretRight/></button>
        <ErrorLine text={action.error}/>
        <h3>旧版模板</h3>
        <div className="file-list">{workspaces.data?.map(w=><button key={w.id} onClick={()=>{example(w.id);library(false)}} disabled={action.busy}>
          <span>{w.id==='shipping-demo'?'函数修复 · ':''}{w.title}</span><CaretRight/>
        </button>)}</div>
      </section>
    </Modal>}
    {ws?<LegacyExample key={ws.id} ws={ws} workspaces={workspaces.data||[]} change={example} cluster={cluster}/>:
    <section className="panel goal-entry">
      <textarea id="goal-input" aria-label="任务目标" placeholder="例如，合并两地订单，按最新版本去重，汇总各地区收入并生成报告。" rows={3} maxLength={4096} value={goal} disabled={viewer||action.busy} onChange={e=>setGoal(e.target.value)}
        onKeyDown={e=>{if((e.ctrlKey||e.metaKey)&&e.key==='Enter')void submit('auto')}}/>
      <Attachments files={files} onChange={setFiles} cluster={cluster} disabled={disabled}/>
      <div className="permission-line row wrap">
        <ShieldCheck/>
        {caps.data?.planner==='G1'?<small><b>规则模式</b></small>:<small>{caps.data?<b>模型规划</b>:'读取能力中…'}</small>}
        {caps.data?.planner!=='G1'&&<label className="row"><input type="checkbox" checked={allowData} onChange={e=>authorize(e.target.checked)} disabled={disabled}/>允许向模型发送内容</label>}
        <label className="row"><input type="checkbox" checked={share} onChange={e=>grant(e.target.checked)} disabled={disabled}/>允许共享新建</label>
        {share&&<input placeholder="如 report.json" aria-label="共享文件名" value={publish} onChange={e=>filename(e.target.value)} disabled={disabled}/>}
      </div>
      {advanced&&<section id="advanced" className="goal-options">
        <label>截止时间<input type="datetime-local" value={deadline} onChange={e=>setDeadline(e.target.value)}/></label>
        <label>模型调用上限<input type="number" min="0" value={modelCalls} onChange={e=>modelLimit(e.target.value)}/></label>
        <label>工具调用上限<input type="number" min="1" value={toolCalls} onChange={e=>toolLimit(e.target.value)}/></label>
        <label>最长运行时间（秒）<input type="number" min="1" value={timeout} onChange={e=>limit(e.target.value)}/></label>
        <label>固定执行节点<select value={node} onChange={e=>place(e.target.value)}><option value="">自动选择</option>
          {nodes.map(n=><option key={n.node} value={n.node} disabled={!n.online}>{n.node} {!n.online&&'· 离线'}</option>)}</select></label>
        <label>优先级覆盖<select value={priority} onChange={e=>setPriority(e.target.value)}><option value="">自动分级</option><option value="0">P0 · 高</option><option value="1">P1 · 普通</option><option value="2">P2 · 低</option></select></label>
        <label className="row"><input type="checkbox" checked={background} onChange={e=>sendToBack(e.target.checked)}/>后台运行</label>
      </section>}
      <div className="row wrap goal-actions">
        <button className="settings" aria-expanded={advanced} aria-controls="advanced" disabled={viewer} onClick={()=>expand(!advanced)}><SlidersHorizontal/>{advanced?'收起设置':priority||node||deadline||background||modelCalls||toolCalls||timeout?'自定义安排':'自动安排'}</button>
        <div className="row push">
          {!viewer&&<button className="outline" onClick={()=>void submit('preview')} disabled={disabled||!goal.trim()}><Eye/>先看计划</button>}
          <button className="primary ts-button" title="Ctrl + Enter" onClick={()=>void submit('auto')} disabled={disabled||!goal.trim()}><PaperPlaneRight/>{viewer?'只读账户':action.busy?'处理中':'开始执行'}</button>
        </div>
      </div>
    </section>}
      <div className="row spread wrap run-tools">
        <h2>
          <ClockCounterClockwise />
          最近任务 <em>{matched.length}</em>
        </h2>
        <div className="row wrap">
          <label className="with-icon">
            <MagnifyingGlass />
            <input
              type="search"
              placeholder="目标、工作区或 ID"
              aria-label="搜索任务"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
            />
          </label>
          <select aria-label="筛选任务状态" value={filter} onChange={(e) => setFilter(e.target.value)}>
            <option value="">全部状态</option>
            <option value="active">未结束</option>
            {Array.from(new Set(runs.map((r) => r.state).concat(filter && filter !== 'active' ? [filter] : []))).map(
              (state) => (
                <option key={state} value={state}>
                  {states[state] || state}
                </option>
              ),
            )}
          </select>
          <label className="outline row replay-open">
            <UploadSimple />
            打开回放
            <input
              aria-label="打开回放文件"
              type="file"
              accept=".json"
              onChange={(e) => {
                const file = e.target.files?.[0]
                e.target.value = ''
                if (!file) return
                void action.run(async () => {
                  if (file.size > 8 * 1024 * 1024) throw new Error('回放文件上限为 8 MiB')
                  const run = JSON.parse(await file.text())
                  if (
                    typeof run?.goal !== 'string' ||
                    typeof run?.run_id !== 'string' ||
                    !Array.isArray(run.events) ||
                    !run.events.length ||
                    run.events.some(
                      (e: Run['events'][number]) =>
                        !e ||
                        !Number.isInteger(e.seq) ||
                        typeof e.kind !== 'string' ||
                        typeof e.ts !== 'number' ||
                        (e.step_id != null && typeof e.step_id !== 'string'),
                    )
                  )
                    throw new Error('请使用任务详情导出的回放 JSON')
                  setReplay(run)
                })
              }}
            />
          </label>
          <button className="icon" aria-label="刷新任务" onClick={history.refresh}>
            <ArrowsClockwise />
          </button>
        </div>
      </div>
      {!linked && history.timestamp > 0 && <small>缓存于 {dateTime(history.timestamp)}</small>}
      <div className="panel run-list">
        {matched.map((r) => (
          <button key={r.run_id} onClick={() => go(runLink(r.run_id))}>
            <span>
              <strong>{r.goal}</strong>
              <small>{r.schema_version===2?progress(r):r.workspace_id}</small>
            </span>
            <Status value={r.state} />
            <time>{dateTime(r.created_at)}</time>
            <span className="row task-next">{nextAction(r.state)} <CaretRight/></span>
          </button>
        ))}
        {!matched.length && (
          <Empty>
            {!linked
              ? '等待 Core 连接'
              : !history.data
                ? '正在读取任务'
                : !runs.length
                  ? '提交首个目标后，可在这里查看执行计划和产物。'
                  : '没有匹配的任务'}
          </Empty>
        )}
      </div>
    </main>
}
