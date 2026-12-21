import {useState} from 'react'
import {Check, Paperclip, Plus, UploadSimple, X} from '@phosphor-icons/react'
import type {Cluster} from './cluster'
import {assetKinds, assetSize, type Asset, type AssetKind} from './goals'
import {Modal, useAction, ErrorLine, Empty} from './ui'
import {useResource} from './runs'

const maxBytes=1024*1024
const hints:Record<AssetKind,string>={
  numbers:'[4, 7, -3, 12]',orders:'[["T1","北京",120,1], ["T2","广州",-5,1]]',
  text:'输入要统计词频的文本，用空格或换行分词',source:'def solve(x):\n    return x',tests:'[[2, 2], [3, 3]]'
}
export const exampleFiles = [
  {name:'北区订单.json',kind:'orders',node:'b',value:[['be-3','北京',120,1],['gu-5','广州',70,1]]},
  {name:'南区订单.json',kind:'orders',node:'c',value:[['be-3','北京',150,2],['gu-8','广州',-10,1]]},
  {name:'北区留言.txt',kind:'text',node:'b',value:'物流 发票 物流 退款'},
  {name:'南区留言.txt',kind:'text',node:'c',value:'退款 退款 发票'},
]
export function sizeError(list:Asset[]) {
  return list.length>8 || list.reduce((sum,a)=>sum+a.size,0)>maxBytes?'附件合计上限 8 份、1 MiB，请拆分后重试。':''
}
export function AssetSummary({file}:{file:Asset}){
  return <span className="file-desc"><strong>{file.name}</strong>
  <small>{assetKinds[file.kind]} · {file.locations.join(' / ')} · {assetSize(file.size)} · v{file.version} · {file.transfer?'允许跨节点':'限原节点'}</small></span>
}
export function Attachments({cluster,files,onChange,disabled}:{cluster:Cluster;files:Asset[];onChange:(files:Asset[])=>void;disabled?:boolean}) {
  const [show,setShow]=useState(false)
  return <>
    <div className="row wrap attachments">
      <button type="button" className="outline" onClick={()=>setShow(true)} disabled={disabled}><Plus/>添加数据</button>
      {files.map(a=><button type="button" key={a.asset_id} title={a.name+' · '+(a.transfer?'允许跨节点':'限原节点')+' · '+a.sha256} className="file-tag" aria-label={'移除 '+a.name} disabled={disabled} onClick={()=>onChange(files.filter(f=>f.asset_id!==a.asset_id))}>
        <Paperclip/><span className="ellipsis">{a.name}</span><small>{a.locations.join(' / ')}</small><X/>
      </button>)}
    </div>
    {show && <AssetPicker cluster={cluster} files={files} confirm={(next)=>{onChange(next);setShow(false)}} close={()=>setShow(false)}/>}
  </>
}
function AssetPicker({cluster,files,confirm,close}:{cluster:Cluster;files:Asset[];confirm:(files:Asset[])=>void;close:()=>void}) {
  const {client,nodes,linked}=cluster
  const catalog=useResource<Asset[]>(client,'assets',30000,linked)
  const [chosen,setChosen]=useState(files)
  const [adding,upload]=useState(false)
  const [name,naming]=useState('')
  const [value,edit]=useState('')
  const [kind,setKind]=useState<AssetKind>('numbers')
  const [node,place]=useState('b')
  const [transfer,allow]=useState(false)
  const action=useAction()
  const total=chosen.reduce((sum,a)=>sum+a.size,0)
  const list=[...new Map([...(catalog.data||[]),...chosen].map(f=>[f.asset_id,f])).values()]
  function toggle(a:Asset) {
    const next=chosen.some(f=>f.asset_id===a.asset_id)?chosen.filter(f=>f.asset_id!==a.asset_id):[...chosen,a]
    action.setError(sizeError(next))
    if(!sizeError(next)) setChosen(next)
  }
  function submit(){
    void action.run(async()=>{
      if(total+new TextEncoder().encode(value).length>maxBytes || chosen.length>=8) throw new Error('附件合计上限 8 份、1 MiB，请拆分后重试。')
      const content=['text','source'].includes(kind)?value:JSON.parse(value)
      const a=await client.request<Asset>('assets',{hub:true,admin:true,body:{name:name.trim()||assetKinds[kind],kind,value:content,node,transfer}})
      const next=[...chosen.filter(f=>f.asset_id!==a.asset_id),a]
      if(sizeError(next)) throw new Error(sizeError(next))
      setChosen(next)
      catalog.refresh()
      naming(''); edit(''); allow(false);upload(false)
    })
  }
  return <Modal title="添加数据" close={close} drawer>
    <div className="row wrap">{['已授权快照','上传或粘贴'].map((s,i)=><button key={s} type="button" aria-pressed={adding===!!i} className={adding===!!i?'filter':'outline'} disabled={action.busy} onClick={()=>{upload(!!i);action.setError('')}}>{s}</button>)}</div>
    <ErrorLine text={action.error||catalog.error}/>
    {adding ? <div className="stack file-add">
      <label className="outline row replay-open"><UploadSimple/>选择 JSON、TXT 或 .py 文件
        <input aria-label="上传文件" type="file" accept=".json,.txt,.py" disabled={action.busy} onChange={e=>{
          const f=e.target.files?.[0];e.target.value=''
          if(f) void action.run(async()=>{
            if(f.size+total>maxBytes) throw new Error('文件超出附件上限 1 MiB，请拆分后上传。')
            const source=await f.text()
            const ext=f.name.split('.').pop()?.toLowerCase()
            let type:AssetKind
            if(ext==='py') type='source'
            else if(ext==='txt') type='text'
            else if(ext==='json'){
              const input=JSON.parse(source)
              type=Array.isArray(input?.[0])?(input[0].length===4?'orders':'tests'):'numbers'
            }else throw new Error('请选择 JSON、TXT 或 .py 文件。')
            setKind(type);edit(source);naming(f.name)
          })
        }}/>
      </label>
      <label>快照名称<input value={name} placeholder={assetKinds[kind]} maxLength={96} onChange={e=>naming(e.target.value)}/></label>
      <div className="row wrap">
        <label>数据类型<select value={kind} onChange={e=>setKind(e.target.value as AssetKind)}>{Object.entries(assetKinds).map(([k,v])=><option value={k} key={k}>{v}</option>)}</select></label>
        <label>存放节点<select value={node} onChange={e=>place(e.target.value)}>{nodes.map(n=><option value={n.node} key={n.node} disabled={!n.online}>{n.node} {n.node===cluster.local.node?'· 本机':''} {!n.online?'· 离线':''}</option>)}</select></label>
      </div>
      <label>输入内容<textarea className="mono" spellCheck={false} rows={6} placeholder={hints[kind]} value={value} onChange={e=>edit(e.target.value)}/></label>
      <label className="row"><input type="checkbox" checked={transfer} onChange={e=>allow(e.target.checked)}/>允许在集群节点之间传输此快照</label>
      <button type="button" className="primary" disabled={!linked||!value.trim()||action.busy} onClick={submit}>保存并选中</button>
    </div> : <>
      <div className="file-list">{list.map(a=>{
        const chosenHere=chosen.some(f=>f.asset_id===a.asset_id)
        return <button type="button" key={a.asset_id} aria-pressed={chosenHere} onClick={()=>toggle(a)} title={a.sha256}>
          <AssetSummary file={a}/>{chosenHere?<Check/>:<Plus/>}
        </button>
      })}
      {!list.length&&<Empty>{catalog.data?'暂无快照，可上传文件或粘贴内容。':'正在读取快照'}</Empty>}</div>
      <div className="row wrap spread file-confirm"><small>已选 {chosen.length} / 8 · {assetSize(total)} / 1 MiB</small><button type="button" className="primary" onClick={()=>confirm(chosen)}>确认选择</button></div>
    </>}
  </Modal>
}
