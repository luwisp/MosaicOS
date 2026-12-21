import {useEffect, useState} from 'react'
import {ArrowLeft, Check, DownloadSimple, FlowArrow, List, PencilSimple, Play, Queue, Stop, X} from '@phosphor-icons/react'
import type { Cluster } from './cluster'
import {dateTime,id,pretty} from './api'
import {go,download,duration,isFinal} from './runs'
import {type GoalRun,type GoalStep,type Revision, stepName, stepLabel, progress} from './goals'
import {Attachments,AssetSummary} from './Assets'
import {Modal,CopyId,Empty,ErrorLine,useAction} from './ui'
import {DataView} from './StructuredData'
import {SmartContent} from './Markdown'
import {Status,PlanGraph} from './PlanGraph'
import {DecisionView,GoalTimeline} from './GoalTimeline'
import {Events} from './RunDetail'

function useNarrow(){
  const [narrow,switchTo]=useState(()=>matchMedia('(max-width: 760px)').matches)
  useEffect(()=>{
    const media=matchMedia('(max-width: 760px)')
    const update=()=>switchTo(media.matches)
    media.addEventListener('change',update)
    return ()=>media.removeEventListener('change',update)
  },[])
  return narrow
}

function StepInfo({step:s,revision,run,pick}:{step:GoalStep;revision:Revision;run:GoalRun;pick:(id:string)=>void}) {
  const steps=revision.steps
  const inputs=Object.entries(s.in||{}).flatMap(([port,value])=>[value].flat().map(ref=>({port,ref})))
  const toName=(ref:string)=>steps.find(a=>a.id===ref.slice(0,-4))
  const passed=s.started_at!=null&&s.ended_at!=null
  return <section className="step-evidence info">
    <div className="row wrap spread"><h3>{stepName(s)}</h3><Status value={s.reused?'reused':s.state||'pending'}/></div>
    <small>{s.system?'系统插入':run.planner==='G2'?'模型建议':'业务步骤'} · {s.tool}</small>
    <h4>输入来源</h4>
    {inputs.map(({port,ref},i)=>{
      const file=revision.assets?.find(a=>'asset:'+a.asset_id===ref)
      const origin=toName(ref)
      return <div key={i} className="row wrap source-row">
        <small>{port}</small>{file?<AssetSummary file={file}/>:origin?<button className="text" onClick={()=>pick(origin.id)}>{stepName(origin)} · {origin.id}</button>:<span>{ref}</span>}
      </div>
    })}
    {!inputs.length&&<small>无输入引用</small>}
    <dl className="fields">
      <dt>主机</dt><dd>{s.host||'未记录'}</dd>
      <dt>节点</dt><dd>{s.node||'待分配'}</dd>
      <dt>执行器</dt><dd>{s.executor||'—'}</dd>
      <dt>耗时</dt><dd>{passed?duration(Math.max(0,s.ended_at!-s.started_at!)):'—'}</dd>
      <dt>输出</dt><dd>{s.sha256?<CopyId value={s.sha256}/>:s.reused?'复用已验证结果':'无输出摘要'}</dd>
    </dl>
    {s.output!=null&&<details><summary>输出引用</summary><DataView data={s.output} compact allowRaw/></details>}
    <DecisionView step={s}/>
    <details><summary>完整步骤记录</summary><DataView data={s} compact allowRaw/></details>
  </section>
}
function Changes({previous,current}:{previous:Revision;current:Revision}){
  const removed=previous.steps.slice()
  const added:GoalStep[]=[], changed:GoalStep[]=[]
  for(const s of current.steps) {
    const same=removed.find(v=>v.id===s.id&&v.tool===s.tool) || removed.find(v=>v.tool===s.tool)
    if(!same) added.push(s)
    else {
      removed.splice(removed.indexOf(same),1)
      if(JSON.stringify([same.in,same.args])!==JSON.stringify([s.in,s.args]))changed.push(s)
    }
  }
  const groups:[string,GoalStep[]][]=[['新增',added],['删除',removed],['输入或参数已变',changed],['复用',current.steps.filter(s=>s.reused)]]
  return <div className="revision-change">
    <strong>对比第 {previous.plan_rev} 版</strong>
    {groups.map(([title,list])=><span key={title}>{title} {list.length}{list.length?' · '+list.map(stepName).join('、'):''}</span>)}
  </div>
}
function Plan({run,revision,at}:{run:GoalRun;revision:Revision;at:number}){
  const steps=revision.steps||[]
  const narrow=useNarrow()
  const [selected,pick]=useState('')
  const [mode,choose]=useState('graph')
  const active=narrow&&mode==='graph'?'list':mode
  const display=steps.map(s=>({...s,kind:s.tool,label:stepLabel(s,revision),step_id:s.id,state:s.state||'pending',needs:s.needs||[]}))
  const current=display.find(s=>s.id===selected)||display.find(s=>['running','failed','blocked','wait_approval'].includes(s.state))||display[0]
  const detail=current&&<StepInfo step={current} revision={revision} run={run} pick={pick}/>
  const views:[[string,string,typeof List],...[string,string,typeof List][]]=[['graph','执行图',FlowArrow],['list','步骤列表',List],['lanes','调度详情',Queue]]
  const previous=run.revisions?.filter(r=>r.plan_rev<revision.plan_rev).sort((a,b)=>b.plan_rev-a.plan_rev)[0]
  return <>
    {previous&&<Changes previous={previous} current={revision}/>}
    <div className="panel plan-shell">
      <div className="row wrap spread plan-head">
        <div className="row wrap">{views.filter(([key])=>key!=='graph'||!narrow).map(([key,label,Icon])=><button className={active===key?'filter':'outline'} aria-pressed={active===key} key={key} onClick={()=>choose(key)}><Icon/>{label}</button>)}</div>
        <small>{steps.length} 步 · {steps.filter(s=>s.system).length} 项系统检查与交付</small>
      </div>
      <div className="goal-inspector">
        {active==='graph'?<PlanGraph steps={display} selected={current} select={pick}/>:active==='lanes'?<GoalTimeline revision={revision} at={at} select={pick}/>:
          <div className="step-list">{display.map((s,i)=>{
            const parallel=display.filter(n=>n.needs.length===s.needs.length&&n.needs.every(d=>s.needs.includes(d))).length>1
            return <button key={s.id} aria-pressed={current===s} onClick={()=>pick(s.id)}>
              <small>{i+1}</small><span><strong>{stepLabel(s,revision)}</strong>
                <small>{s.system?'系统插入 · ':''}{parallel?'可并行 · ':''}{s.node||''} {s.needs.length?'依赖 '+s.needs.join('、'):'无前置步骤'}</small>
              </span><Status value={s.reused?'reused':s.state}/>
            </button>
          })}{!steps.length&&<Empty>暂未生成可执行步骤。</Empty>}</div>}
        {narrow?selected&&<Modal title="步骤详情" close={()=>pick('')} drawer>{detail}</Modal>:detail}
      </div>
    </div>
  </>
}
function RevisionEditor({run,cluster,refresh,close}:{run:GoalRun;cluster:Cluster;refresh:()=>void;close:()=>void}){
  const [snapshot]=useState(run)
  const [goal,setGoal]=useState(snapshot.goal)
  const [files,attach]=useState(snapshot.assets||[])
  const action=useAction()
  const clarify=snapshot.state==='needs_input'
  const changed=run.version!==snapshot.version
  const submit=()=>action.run(async()=>{
    await cluster.client.request('runs/'+id(run.run_id)+'/'+(clarify?'clarify':'replan'),{admin:true,hub:true,body:{expected_version:snapshot.version,goal:goal.trim(),asset_ids:files.map(a=>a.asset_id)}})
    close()
    refresh()
  })
  return <Modal drawer title={clarify?'补充输入':'修改计划'} close={close}>
    <ErrorLine text={action.error||(changed?'任务已更新，请关闭后重新核对。':'')}/>
    <label>任务目标<textarea rows={5} value={goal} maxLength={4096} onChange={e=>setGoal(e.target.value)}/></label>
    <Attachments files={files} onChange={attach} cluster={cluster} disabled={action.busy||changed}/>
    <small>沿用原有预算与授权。{snapshot.publish?'共享新建目标 · '+snapshot.publish:'未授权共享写入。'}</small>
    <button className="primary" disabled={!cluster.linked||action.busy||changed||!goal.trim()} onClick={submit}>生成新计划</button>
  </Modal>
}
interface Details {
  run:GoalRun;cluster?:Cluster;refresh?:()=>void;timestamp?:number;error?:string;now?:number;close?:()=>void
}
export function GoalDetail({run,cluster,refresh,timestamp,error,now,close}:Details){
  const action=useAction()
  const [selected,view]=useState(0)
  const [edit,editing]=useState(false)
  const [cancel,confirm]=useState(false)
  const [sent,lock]=useState<number>()
  const [position,seek]=useState(run.events?.length||1)
  const rev=run.revisions?.find(r=>r.plan_rev===selected)
  const historical=!!rev&&selected!==run.plan_rev
  const revision=historical?rev:run
  const live=!!cluster&&!historical
  const admin=live&&!!cluster.client.admin
  const canAct=admin&&!isFinal(run)
  const locked=action.busy||!cluster?.linked||sent===run.version
  const approval=run.state==='wait_approval'?run.approval:undefined
  const at=run.ended_at||(!cluster?run.events.at(-1)?.ts:!cluster.linked?timestamp:now)||run.created_at
  const verify=run.steps?.filter(s=>s.tool.startsWith('verify.')||s.tool==='readback')||[]
  const next:Record<string,string>={preview:'确认计划后开始执行',needs_input:'请补充所需输入',wait_approval:'等待管理员核对并批准',paused:'确认后继续执行',running:'等待步骤完成',planning:'正在生成计划',completed:run.artifacts?.length?'可下载产物':'查看回答'}
  const post=(op:string,body:object={expected_version:run.version})=>action.run(async()=>{
    if(!canAct||locked)return
    try{
      await cluster!.client.request('runs/'+id(run.run_id)+'/'+op,{hub:true,admin:true,body})
      lock(run.version)
      confirm(false)
    } finally {refresh?.()}
  })
  function save(name:string,hash:string) {
    void action.run(async()=>{
      const file=await cluster!.client.artifact(run.run_id,name)
      if(crypto.subtle) {
        const digest=await crypto.subtle.digest('SHA-256',await file.arrayBuffer())
        if(Array.from(new Uint8Array(digest),b=>b.toString(16).padStart(2,'0')).join('')!==hash)throw new Error('下载中止，文件与交付摘要不一致。')
      }
      download(file,name)
    })
  }
  const reason=typeof run.error==='string'?run.error:run.error?[run.error.code,run.error.message].filter(Boolean).join(' · '):''
  const events=historical?run.events.filter(e=>e.body?.plan_rev===revision.plan_rev):cluster?run.events:run.events.slice(0,position)
  return <main className="page stack run-page goal-detail">
    <div className="row wrap spread">
      <button className="text" onClick={()=>close?close():go('runs')}><ArrowLeft/>返回工作台</button>
      <CopyId value={run.run_id}/>
      <div className="row wrap">
        {live&&<button className="outline" disabled={!run.events.length} onClick={()=>download(new Blob([pretty(run)],{type:'application/json'}),run.run_id+'.json')}><DownloadSimple/>导出回放</button>}
        {canAct&&<button className="outline reject" disabled={locked} onClick={()=>confirm(true)}><Stop/>取消任务</button>}
      </div>
    </div>
    <ErrorLine text={error||action.error||(!historical&&reason)||''}/>
    {cluster&&!cluster.linked&&<small>缓存于 {dateTime(timestamp)}</small>}
    {!cluster&&<div className="banner">离线回放 · 只读 · 以下为导出时的计划与结果</div>}
    <div className="row wrap run-title">
      {!historical&&<Status value={run.state}/>}<h1>{revision.goal}</h1>
    </div>
    <div className="row wrap spread revision-head">
      <div className="row wrap">
        {!!run.plan_rev&&<select aria-label="计划版本" value={revision.plan_rev} onChange={e=>view(+e.target.value===run.plan_rev?0:+e.target.value)}>
          <option value={run.plan_rev}>第 {run.plan_rev} 版 · 当前</option>
          {run.revisions?.filter(r=>r.plan_rev!==run.plan_rev).map(r=><option key={r.plan_rev} value={r.plan_rev}>第 {r.plan_rev} 版 · 只读</option>)}
        </select>}
        {historical?<small>历史版本 · 仅供查看</small>:<div className="row wrap run-overview">
          <span>{run.planner==='G1'?'规则模式':run.planner==='G2'?'模型规划':run.planner}</span>
          {run.state==='running'&&<span>{progress(run)}</span>}<span>已用 {duration(Math.max(0,at-run.created_at))}</span>
          <span>{next[run.state]}</span>
        </div>}
      </div>
      {canAct&&<div className="row wrap">
        {['preview','needs_input'].includes(run.state)&&<button className="outline" disabled={locked} onClick={()=>editing(true)}><PencilSimple/>{run.state==='preview'?'修改计划':'补充输入'}</button>}
        {run.state==='preview'&&<button className="primary" disabled={locked} onClick={()=>post('start')}><Play/>开始执行</button>}
        {run.state==='paused'&&<button className="primary" disabled={locked} onClick={()=>post('resume')}><Play/>继续执行</button>}
      </div>}
    </div>
    {!historical&&approval&&<section className="panel run-approval">
      <h2>批准共享新建 · {approval.target}</h2>
      <small>仅新建，禁止覆盖</small>
      <pre>{approval.diff}</pre>
      <div className="row spread wrap">
        <CopyId value={approval.sha256} label={'SHA-256 · '+approval.sha256}/>
        {canAct?<div className="row">
          <button className="outline reject" disabled={locked} onClick={()=>post('decision',{approval_id:approval.approval_id,approve:false})}><X/>拒绝发布</button>
          <button className="primary" disabled={locked} onClick={()=>post('decision',{approval_id:approval.approval_id,approve:true})}><Check/>批准发布</button>
        </div>:<small>只读</small>}
      </div>
    </section>}
    {!historical&&(verify.length>0||run.answer!=null||!!run.artifacts?.length)&&<section className="panel outcome">
      <div className="row wrap spread">
        <h2>{run.answer!=null?'任务结果':'验证与交付'}</h2>
        <div className="row wrap">{verify.map(v=><span className="row" key={v.id}>{stepName(v)}<Status value={v.state||'pending'}/></span>)}</div>
      </div>
      {run.answer!=null&&<SmartContent content={run.answer} allowRaw/>}
      {run.artifacts?.map(a=><div className="row spread wrap" key={a.name}>
        <b>{a.name}</b><CopyId value={a.sha256} label={'SHA-256 · '+a.sha256.slice(0,20)+'…'}/>
        {live&&<button className="outline" disabled={action.busy||!cluster.linked} onClick={()=>save(a.name,a.sha256)}><DownloadSimple/>下载</button>}
      </div>)}
    </section>}
    {revision.steps?.length>0&&<Plan key={revision.plan_rev} run={run} revision={revision} at={at}/>}
    {!historical&&<details className="panel tech"><summary>任务输入与用量 · {run.assets?.length||0} 份附件</summary>
      {run.assets?.map(a=><div key={a.asset_id} className="row spread wrap"><AssetSummary file={a}/><CopyId value={a.sha256}/></div>)}
      {run.usage&&<p>工具调用 {run.usage.tool_calls} 次 · 模型调用 {run.usage.model_calls} 次 · 输出 {run.usage.output_tokens} tokens</p>}
      {run.memory!=null&&<><h4>本次引用的记忆</h4><DataView data={run.memory} compact/></>}
      {run.proposal!=null&&<details><summary>业务提案与编译摘要</summary><DataView data={{plan_hash:run.plan_hash,proposal:run.proposal}} compact allowRaw/></details>}
      <small>创建于 {dateTime(run.created_at)}{run.ended_at?' · 结束于 '+dateTime(run.ended_at):''}</small>
    </details>}
    {!cluster&&!historical&&<div className="row playback-cursor">
      <label htmlFor="cursor">回放事件</label>
      <input id="cursor" type="range" value={position} min={1} max={run.events.length} onChange={e=>seek(+e.target.value)}/>
      <span>{position} / {run.events.length}</span>
    </div>}
    {events.length>0&&<div className="panel goal-events"><Events events={events}/></div>}
    {edit&&canAct&&cluster&&refresh&&<RevisionEditor run={run} cluster={cluster} refresh={refresh} close={()=>editing(false)}/>}
    {cancel&&canAct&&<Modal title="取消任务" close={()=>confirm(false)}>
      <p>停止待执行及在途步骤，已写入的文件会保留。</p>
      <div className="actions"><button className="outline" onClick={()=>confirm(false)}>返回</button>
        <button className="danger" disabled={locked} onClick={()=>post('cancel')}>确认取消</button>
      </div>
    </Modal>}
  </main>
}
