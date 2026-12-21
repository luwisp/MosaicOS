import {ArrowRight, FolderOpen, PaperPlaneRight} from '@phosphor-icons/react'
import {useState,useRef} from 'react'
import type {Cluster} from './cluster'
import {useAction,ErrorLine,Priority} from './ui'
import {go,runLink,type Run,type Workspace} from './runs'

export function LegacyExample({cluster,ws,workspaces,change}:{cluster:Cluster;ws:Workspace;workspaces:Workspace[];change:(id:string)=>void}) {
  const {client,nodes,linked}=cluster
  const [source,setSource]=useState('')
  const [goal,setGoal]=useState(ws.example)
  const [priority,setPriority]=useState(1)
  const [placement,setPlacement]=useState('auto')
  const request=useRef({fingerprint:'',key:''})
  const action=useAction()
  const submit = () =>
    action.run(async () => {
      if (!ws || !client.admin || !linked || !goal.trim()) return
      const inputs = ws.sample ? JSON.parse(source || JSON.stringify(ws.sample)) : undefined
      const body = { inputs, goal: goal.trim(), workspace_id: ws.id, priority, placement }
      const fingerprint = JSON.stringify(body)
      if (request.current.fingerprint !== fingerprint)
        request.current = {
          fingerprint,
          key: Array.from(crypto.getRandomValues(new Uint8Array(16)), (v) => v.toString(16).padStart(2, '0')).join(''),
        }
      const run = await client.request<Run>('runs', {
        hub: true,
        admin: true,
        body: { ...body, request_id: request.current.key },
      })
      request.current.fingerprint = ''
      go(runLink(run.run_id))
    })
  return <>
    <ErrorLine text={action.error}/>
        <form
          className="panel run-form"
          onSubmit={(e) => {
            e.preventDefault()
            void submit()
          }}
        >
          <div className="row spread wrap">
            <label htmlFor="run-goal">
              <h2>新建任务</h2>
            </label>
            {ws?.example && (
              <button
                type="button"
                className="text"
                disabled={action.busy}
                onClick={() => {
                  setGoal(ws.example)
                  document.getElementById('run-goal')?.focus()
                }}
              >
                填入示例 <ArrowRight />
              </button>
            )}
          </div>
          <textarea
            id="run-goal"
            aria-label="任务目标"
            placeholder={ws?.example || '描述目标、期望的产物和需要批准的操作…'}
            value={goal}
            disabled={action.busy || !client.admin}
            maxLength={4096}
            onChange={(e) => setGoal(e.target.value)}
            onKeyDown={(e) => {
              if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') e.currentTarget.form?.requestSubmit()
            }}
          />
          {ws?.sample && (
            <label>两端输入 · JSON
              <textarea aria-label="两端输入" spellCheck={false} disabled={!client.admin}
                value={source || JSON.stringify(ws.sample, null, 2)}
                onChange={e => setSource(e.target.value)} />
            </label>
          )}
          <div className="row wrap run-settings">
            <FolderOpen />
            <select
              aria-label="工作区"
              value={ws?.id || ''}
              onChange={(e) => {
                const w = workspaces.find((w) => w.id === e.target.value)
                if (goal === ws?.example) setGoal(w?.example || '')
                change(e.target.value)
                setSource('')
              }}
            >
              {workspaces.map((w) => (
                <option key={w.id} value={w.id}>
                  {w.title || w.id}
                </option>
              ))}
              {!ws && <option value="">暂无可用工作区</option>}
            </select>
            <select aria-label="执行节点" value={placement} onChange={(e) => setPlacement(e.target.value)}>
              <option value="auto">自动选点</option>
              {nodes
                .filter((n) => ['b', 'c'].includes(n.node))
                .map((n) => (
                  <option key={n.node} disabled={!n.online} value={n.node}>
                    节点 {n.node}
                  </option>
                ))}
            </select>
            <Priority value={priority} change={setPriority} />
            <button
              type="submit"
              className="primary push"
              title="Ctrl + Enter"
              disabled={!client.admin || !linked || !ws || !goal.trim() || action.busy}
            >
              <PaperPlaneRight />
              {client.admin ? (action.busy ? '提交中' : '提交任务') : '只读账户'}
            </button>
          </div>
        </form>
  </>
}
