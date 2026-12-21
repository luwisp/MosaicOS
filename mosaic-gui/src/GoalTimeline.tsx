import {useState} from 'react'
import {type GoalStep, type Decision, explain, stepLabel,type Revision} from './goals'
import {duration} from './runs'
import {Empty} from './ui'
import {DataView} from './StructuredData'

const labels={ready:'就绪等待',resources:'资源等待',dispatch:'派发与启动',run:'执行',model:'模型等待',approval:'审批'}
type Segment={label:keyof typeof labels;start:number;end:number}
const blocked=(d?:Decision)=>d?.type==='blocked'
function segments(step:GoalStep,at:number){
  const parts:Segment[]=[]
  function add(label:Segment['label'],start?:number,end?:number) {
    if(start!=null && end!=null && start<end) parts.push({label,start,end})
  }
  const waiting=blocked(step.decision)||step.state==='blocked'?'resources':'ready'
  const approval=step.tool==='gate'
  const pending=step.dispatched_at??step.started_at??step.ended_at??at
  const model=step.node==='gateway'||step.host==='gateway'
  if(approval) add('approval',step.ready_at??step.started_at,step.ended_at??at)
  else {
    const blockedAt=step.wait_history?.[0]?.at
    if(blockedAt!=null&&!model){
      add('ready',step.ready_at,blockedAt)
      add('resources',blockedAt,pending)
    }else add(model?'model':waiting,step.ready_at,pending)
    add('dispatch',step.dispatched_at,step.started_at??step.ended_at??at)
    add('run',step.started_at,step.ended_at??at)
  }
  return parts
}
export function DecisionView({step}:{step:GoalStep}){
  const d=step.decision
  const candidates=d?.candidates||[]
  const others=candidates.filter(c=>c.node!==step.node)
  const selected=candidates.find(c=>c.node===step.node)
  const why=step.reason||d?.reason||selected?.reason
  return <div className="stack decision">
    {why&&<p>{step.node?'选择依据':'等待原因'} · {explain(why)}</p>}
    {!why&&step.node&&candidates.length>0&&<p>已选择 {step.node}，共评估 {candidates.length} 个节点。</p>}
    {step.wait_history?.map(w=><small key={w.decision_id}>曾等待 · {explain(w.reason)} · 决策 #{w.decision_id.slice(0,10)}</small>)}
    {others.length>0&&<div><h4>其他候选</h4>{others.map(c=><div className="row spread wrap" key={c.node}><b>{c.node}</b><span>{c.reason?explain(c.reason):'参与评估'}</span></div>)}</div>}
    {d?.snapshot?.grantable&&<small>派发时可分配 · {d.snapshot.grantable.cpu_m} 毫核 / {d.snapshot.grantable.mem_mib} MiB</small>}
    {d?<details><summary>技术详情 · 决策 #{String(d.decision_id).slice(0,12)}</summary>
      {d.base!=null&&<p>初始 P{d.base} · 生效 {d.effective!=null?'P'+d.effective:'—'} {d.protected?' · 受保护':''}</p>}
      {candidates.map(c=><p key={c.node}>{c.node} · 预计成本 {c.cost_ms!=null?Math.round(c.cost_ms)+' ms':'未估算'}</p>)}
      <DataView data={d} compact allowRaw/>
    </details>:<small>{step.decision_id?'决策 #'+step.decision_id+' 未随快照保存':'无调度决策记录'}</small>}
  </div>
}

export function GoalTimeline({revision,at,select}:{revision:Revision;at:number;select:(id:string)=>void}){
  const [expanded,setExpanded]=useState<Record<string,boolean>>({})
  const lanes=new Map<string,{step:GoalStep;parts:Segment[]}[]>()
  for(const step of revision.steps) {
    const parts=segments(step,at)
    if(!parts.length)continue
    const host=step.host|| (step.tool==='gate'?'审批':step.node?'主机未记录':'待分配')
    if(!lanes.has(host)) lanes.set(host,[])
    lanes.get(host)!.push({step,parts})
  }
  const times=[...lanes.values()].flatMap(items=>items.flatMap(row=>row.parts.flatMap(p=>[p.start,p.end])))
  if(!times.length)return <Empty>执行后显示主机泳道和等待时长。</Empty>
  const start=Math.min(...times)
  const span=Math.max(...times)-start
  return <div className="lanes">
    <div className="row wrap legend">{Object.entries(labels).map(([k,v])=><span className="row" key={k}><i className={'part-'+k}/>{v}</span>)}</div>
    <div className="row spread axis"><span>0</span><span>{duration(span/2)}</span><span>{duration(span)}</span></div>
    {[...lanes].map(([host,rows])=>{
      const open=expanded[host]
      return <section key={host}>
        <button className="row spread lane-head" aria-expanded={!!open} onClick={()=>setExpanded({...expanded,[host]:!open})}>
          <strong>{host} · {rows.length} 步</strong><small>{open?'收起实例':'展开实例'}</small>
        </button>
        {rows.map(({step:s,parts})=><button className="lane-row" key={s.id} onClick={()=>select(s.id)}>
          <span>{stepLabel(s,revision)}{open&&<small>{s.node||'—'} · {s.executor||'未记录实例'}</small>}</span>
          <span className="lane-range">
            <span className="lane-bars">{parts.map(p=><i key={p.label} className={'part-'+p.label} title={labels[p.label]+' '+duration(p.end-p.start)} style={{left:100*(p.start-start)/span+'%',width:100*(p.end-p.start)/span+'%'}}/>)}</span>
            <small>{parts.map(p=>labels[p.label]+' '+duration(p.end-p.start)).join(' · ')}</small>
          </span>
        </button>)}
      </section>
    })}
  </div>
}
