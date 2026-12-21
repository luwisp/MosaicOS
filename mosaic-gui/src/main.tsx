import { lazy, Suspense, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'
import {
  ArrowsClockwise,
  SquaresFour,
  HardDrives,
  GearSix,
  CheckCircle,
  Database,
  PlugsConnected,
  ShieldCheck,
  SignOut,
  TerminalWindow,
  TreeStructure,
  WarningCircle,
} from '@phosphor-icons/react'
import { type Local, Client, errorText } from './api'
import { useCluster } from './cluster'
import { type Account, Login } from './Login'
import { ClusterTop } from './ClusterTop'
import { Console } from './Console'
import { Inspector } from './Inspector'
import { ApprovalCenter, ApprovalDrawer } from './Approvals'
import { Brand, ErrorLine } from './ui'
import { Home } from './Home'
import { RunDetail } from './RunDetail'
import { DispatchTimeline } from './DispatchTimeline'
import { go, useResource } from './runs'
import './styles.css'
import './runs.css'
import './goals.css'
import { Workbench } from './Workbench'
import './coordinator.css'
import './rich.css'

const SystemResources = lazy(() => import('./SystemResources').then(m => ({ default: m.SystemResources })))

const offlineDemo = new URLSearchParams(location.search).get('demo') === 'legacy'
const homePath = offlineDemo ? 'runs' : 'workbench'
const tabs=[
  {name:offlineDemo ? '离线自检' : '任务工作台',path:homePath,icon:SquaresFour},
  {name:'系统资源',path:'resources',icon:HardDrives},
  {name:'系统管理',path:'cluster',icon:GearSix},
]
const management=[
  {name:'集群监控',path:'cluster',icon:TreeStructure},
  {name:'会话控制台',path:'console',icon:TerminalWindow},
  {name:'审批中心',path:'approvals',icon:ShieldCheck},
  {name:'状态与记忆',path:'state',icon:Database},
]
function Dashboard({ account, exit }: { account: Account; exit: () => void }) {
  const cluster = useCluster(account.client, account.initial)
  const [route, setRoute] = useState(location.hash)
  useEffect(() => {
    function changed() {
      setRoute(location.hash)
      window.scrollTo(0, 0)
    }
    window.addEventListener('hashchange', changed)
    return () => window.removeEventListener('hashchange', changed)
  }, [])
  const [path, query] = route.slice(1).split('?')
  const [section, rid] = path.split('/')
  const settings = management.some(t => t.path === section)
  const isDemoRoute = offlineDemo && (section === 'runs' || section === 'dispatch')
  const tab = settings || path === 'resources' || isDemoRoute ? section : homePath
  const current = settings ? 'cluster' : tab === 'dispatch' ? homePath : tab
  const workId = /^workbench\/([a-zA-Z0-9_.-]+)$/.exec(path)?.[1]
  const runId = workId === '.' || workId === '..' ? undefined : workId
  const snapshot = useResource<{ node_list: { online: boolean; host_id: string }[] }>(
    account.client, 'scheduler/snapshot', 10000, cluster.linked,
  )
  const nodes = snapshot.data?.node_list
  const count = nodes && new Set(nodes.filter(node => node.online).map(node => node.host_id)).size
  const [agent, choose] = useState('')
  const { local, linked, approvals, failure, hubError, streaming, refreshing, refresh, notice } = cluster
  return (
    <>
      <header className="top">
        <div className="bar">
          <Brand />
          <nav aria-label="主导航">
            {tabs.map(({ name, path, icon: Icon }) => (
              <button key={name} aria-current={path === current ? 'page' : undefined} onClick={() => go(path)}>
                <Icon size={18} />
                {name}
                {path === 'cluster' && approvals.length > 0 && <b className="badge">{approvals.length}</b>}
              </button>
            ))}
          </nav>
          <div className="row connection">
            <span
              className={'row ' + (failure ? 'red' : !linked || !streaming ? 'orange' : '')}
              title={local.state + (streaming ? ' · SSE 已连接' : ' · SSE 重连中')}
            >
              <PlugsConnected size={18} />
              {linked&&count!=null&&<b>{count} 台主机在线</b>} {account.client.admin ? '管理员' : '普通用户'}
            </span>
            <button
              className={'icon ' + (refreshing ? 'spin' : '')}
              aria-label="刷新"
              title="刷新"
              disabled={refreshing}
              onClick={refresh}
            >
              <ArrowsClockwise />
            </button>
            <button className="icon" aria-label="退出登录" title="退出登录" onClick={exit}>
              <SignOut />
            </button>
          </div>
        </div>
      </header>
      <div className="alerts">
        <ErrorLine text={failure || hubError} />
        {!failure && !hubError && (!linked || !streaming) && (
          <div className="row banner">
            <WarningCircle />
            {!linked
              ? local.state + ' · 仅可操作本机资源，待同步 ' + local.outbox + ' 条'
              : '事件流重连中，可手动刷新查看最新状态'}
          </div>
        )}
      </div>
      {tab === 'workbench' && <Workbench key={runId} client={account.client} runId={runId} />}
      {tab === 'resources' && <Suspense fallback={<p>加载中…</p>}><SystemResources client={account.client} /></Suspense>}
      {settings && <nav className="management" aria-label="系统管理">
        {management.map(({name,path,icon:Icon})=><button key={name} aria-current={tab===path?'page':undefined} onClick={()=>go(path)}><Icon/>{name}</button>)}
      </nav>}
      {tab === 'runs' &&
        (rid && /^[a-zA-Z0-9_.-]+$/.test(rid) && rid !== '.' && rid !== '..' ? (
          <RunDetail key={rid} cluster={cluster} rid={rid} />
        ) : (
          <Home cluster={cluster} />
        ))}
      {tab === 'dispatch' && <DispatchTimeline key={query} cluster={cluster} params={new URLSearchParams(query)} />}
      {tab === 'cluster' && (
        <ClusterTop
          cluster={cluster}
          open={(uri) => {
            choose(uri)
            go('console')
          }}
        />
      )}
      {tab === 'console' && <Console cluster={cluster} selected={agent} choose={choose} />}
      {tab === 'approvals' && <ApprovalCenter cluster={cluster} />}
      {tab === 'state' && <Inspector cluster={cluster} />}
      <ApprovalDrawer
        cluster={cluster}
        open={() => {
          cluster.setDrawer(false)
          go('approvals')
        }}
      />
      {notice && (
        <div role="status" className="toast row">
          <CheckCircle />
          {notice}
        </div>
      )}
    </>
  )
}

function App() {
  const [account, enter] = useState<Account>()
  const [restoring, setRestoring] = useState(!!sessionStorage.getItem('mosaic.token'))
  const [error, setError] = useState('')
  useEffect(() => {
    if (!restoring) return
    const client = new Client(sessionStorage.getItem('mosaic.token')!, sessionStorage.getItem('mosaic.admin') || '')
    client
      .request<Local>('status')
      .then((initial) => enter({ client, initial }))
      .catch((error) => setError(errorText(error)))
      .finally(() => setRestoring(false))
  }, [restoring])
  if (restoring)
    return (
      <div className="login-shell">
        <Brand />
      </div>
    )
  if (!account)
    return (
      <>
        <ErrorLine text={error} />
        <Login
          enter={(profile) => {
            setError('')
            enter(profile)
          }}
        />
      </>
    )
  return (
    <Dashboard
      account={account}
      exit={() => {
        sessionStorage.removeItem('mosaic.token')
        sessionStorage.removeItem('mosaic.admin')
        history.replaceState(null, '', location.pathname)
        enter(undefined)
      }}
    />
  )
}

createRoot(document.getElementById('root')!).render(<App />)
