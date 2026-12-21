import { useState } from 'react'
import { ArrowRight, Eye, EyeSlash, Key, ShieldCheck, LockSimple } from '@phosphor-icons/react'
import { Client, type Local } from './api'
import { Brand, ErrorLine, useAction } from './ui'

// Architecture illustration. Every component is drawn on the same isometric grid.
function Chip({ x, y, orange = false, scale = 1 }: { x: number; y: number; orange?: boolean; scale?: number }) {
  return (
    <g transform={'translate(' + x + ' ' + y + ') scale(' + scale + ')'}>
      <path d="M-68 31 0-7 68 31 0 70Z" fill="#29271e" opacity=".08" />
      <path d="M-68 0 0 38V61L-68 23Z" fill={orange ? '#e85b23' : '#d9d8d0'} />
      <path d="M68 0 0 38V61L68 23Z" fill={orange ? '#b94111' : '#a5a69f'} />
      <path
        d="M-68 0 0-38 68 0 0 38Z"
        fill={orange ? '#ff8043' : '#fff'}
        stroke={orange ? '#f17746' : '#efeee9'}
        strokeWidth="1"
      />
      <path d="M-51 0 0-28 51 0 0 28Z" stroke={orange ? '#fda176' : '#d8d9d1'} strokeWidth="1.4" fill="none" />
      <path d="M-55 18l18 10m-18-6 18 10" stroke={orange ? '#8a3e1f' : '#959791'} strokeWidth="1.8" />
      <path d="m44 25 12-7" stroke={orange ? '#fff' : '#e65e25'} strokeWidth="3" />
      <g transform="matrix(.96 .54 -.96 .54 0 0)" fill={orange ? '#fff' : '#31322f'}>
        <rect x="-17" y="-17" width="15" height="15" rx="2" />
        <rect x="2" y="-17" width="15" height="15" rx="2" fill={orange ? '#fff' : '#ee672e'} />
        <rect x="-17" y="2" width="15" height="15" rx="2" />
        <path d="M2 2H17V17Z" />
      </g>
    </g>
  )
}

function Illustration() {
  return (
    <svg className="illustration" viewBox="0 0 460 500" aria-hidden>
      <defs>
        <pattern id="mesh" width="68" height="38" patternUnits="userSpaceOnUse">
          <path d="M0 0 68 38M0 38 68 0" stroke="#dbdbd4" strokeWidth=".65" fill="none" />
        </pattern>
      </defs>
      <path fill="url(#mesh)" d="M0 -80H460V580H0Z" />
      <g fill="none" strokeWidth="1.6" strokeLinejoin="round">
        <path
          d="M-19 103 102 171 341 38 481 117M-15 409 102 342 306 456 475 361M102 342 34 304 238 190 374 266 483 205"
          stroke="#b5b6af"
        />
        <path
          d="M-20 159 102 228 238 152 374 228 238 304 102 228M238 152V304L102 380 236 455M238 304 374 380 470 326"
          stroke="#ef6828"
        />
        <path
          className="trace"
          d="M-20 159 102 228 238 152 374 228 238 304 102 228"
          stroke="#fff1e5"
          strokeDasharray="5 65"
        />
      </g>
      <Chip x={238} y={108} scale={0.74} />
      <Chip x={102} y={203} scale={0.8} />
      <Chip x={374} y={203} scale={0.8} />
      <Chip x={238} y={251} />
      <Chip x={238} y={218} orange />
      <Chip x={102} y={351} scale={0.69} />
      <Chip x={374} y={351} scale={0.69} />
      {[
        [341, 38],
        [238, 455],
        [34, 304],
        [374, 266],
        [34, 190],
      ].map(([cx, cy]) => (
        <circle key={cx + '-' + cy} cx={cx} cy={cy} r={3.5} fill="#ef6828" stroke="#fff" strokeWidth={1.5} />
      ))}
    </svg>
  )
}

export interface Account {
  client: Client
  initial: Local
}

export function Login({ enter }: { enter: (account: Account) => void }) {
  const [token, setToken] = useState('')
  const [admin, setAdmin] = useState('')
  const [visible, setVisible] = useState(false)
  const action = useAction()
  return (
    <div className="login-shell">
      <section className="login">
        <form
          className="stack"
          onSubmit={(event) => {
            event.preventDefault()
            void action.run(async () => {
              const client = new Client(token.trim(), admin.trim())
              const initial = await client.request<Local>('status')
              if (!initial.node) throw new Error('请通过本机 Daemon 打开控制台')
              if (client.admin) await client.request('approvals', { admin: true })
              sessionStorage.setItem('mosaic.token', client.token)
              sessionStorage.setItem('mosaic.admin', client.admin)
              enter({ client, initial })
            })
          }}
        >
          <Brand />
          <div>
            <h1>连接集群</h1>
            <p>
              本机 Daemon <span className="mono">{location.host}</span>
            </p>
          </div>
          <label>
            访问令牌
            <span className="with-icon">
              <Key />
              <input
                required
                autoFocus
                autoComplete="off"
                type={visible ? 'text' : 'password'}
                placeholder="MOSAIC_TOKEN"
                value={token}
                onChange={(e) => setToken(e.target.value)}
              />
              <button type="button" aria-label={visible ? '隐藏令牌' : '显示令牌'} onClick={() => setVisible(!visible)}>
                {visible ? <EyeSlash /> : <Eye />}
              </button>
            </span>
          </label>
          <label>
            管理令牌 <small>可选，用于进程管理与审批</small>
            <span className="with-icon">
              <ShieldCheck />
              <input
                autoComplete="off"
                type={visible ? 'text' : 'password'}
                placeholder="MOSAIC_ADMIN_TOKEN"
                value={admin}
                onChange={(e) => setAdmin(e.target.value)}
              />
            </span>
          </label>
          <ErrorLine text={action.error} />
          <button className="primary" disabled={!token.trim() || action.busy}>
            {action.busy ? '正在连接…' : '进入控制台'}
            <ArrowRight />
          </button>
          <div className="row muted hint">
            <LockSimple />
            令牌仅保存在当前标签页的会话中
          </div>
        </form>
        <div className="drawing">
          <Illustration />
        </div>
      </section>
    </div>
  )
}
