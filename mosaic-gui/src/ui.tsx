import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'
import { Copy, Check, X, WarningCircle, Tray } from '@phosphor-icons/react'
import { errorText } from './api'

export function Brand() {
  return (
    <div className="brand">
      <img src="/favicon.svg" width="29" height="29" alt="" />
      MosaicOS
    </div>
  )
}

export function ErrorLine({ text }: { text: string }) {
  if (!text) return null
  return (
    <div role="alert" className="warning">
      <WarningCircle size={17} />
      {text}
    </div>
  )
}

export function Empty({ children }: { children: ReactNode }) {
  return (
    <div className="empty">
      <Tray size={27} />
      {children}
    </div>
  )
}

export function State({ state }: { state: string }) {
  const color = ['RUNNING', 'CONNECTED', 'completed'].includes(state)
    ? 'ok'
    : ['FAILED', 'failed', 'rejected'].includes(state)
      ? 'bad'
      : [
            'WAITING_APPROVAL',
            'input-required',
            'SUSPENDED',
            'paused',
            'DEGRADED_LOCAL',
            'RECONCILING',
            'working',
          ].includes(state)
        ? 'attention'
        : ''
  return (
    <span className={'state ' + color}>
      <i />
      {state === 'OFFLINE' ? '离线' : state}
    </span>
  )
}

export function Modal({
  title,
  close,
  drawer,
  children,
}: {
  title: string
  close: () => void
  drawer?: boolean
  children: ReactNode
}) {
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const dialog = ref.current!
    const trigger=document.activeElement
    dialog.showModal()
    return () => {
      dialog.close()
      if(trigger instanceof HTMLElement && trigger.isConnected)trigger.focus({preventScroll:true})
    }
  }, [])
  return (
    <dialog
      className={drawer ? 'drawer' : 'modal'}
      ref={ref}
      onCancel={close}
      aria-label={title}
      onClick={(event) => {
        if (event.target === ref.current) close()
      }}
    >
      <div className="dialog-body">
        <div className="dialog-head row spread">
          <h2>{title}</h2>
          <button aria-label="关闭" className="icon" onClick={close}>
            <X />
          </button>
        </div>
        {children}
      </div>
    </dialog>
  )
}

export function CopyId({ value, label }: { value: string; label?: string }) {
  const [copied, setCopied] = useState(false)
  return (
    <button
      className="copy"
      title={value + ' · 复制'}
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(value)
          setCopied(true)
          setTimeout(() => setCopied(false), 1400)
        } catch {
          window.prompt('请手动复制', value)
        }
      }}
    >
      <span>{label || value}</span>
      {copied ? <Check /> : <Copy />}
    </button>
  )
}

export function useAction() {
  const [busy, setBusy] = useState(false)
  const lock = useRef(false)
  const [error, setError] = useState('')
  async function run(fn: () => Promise<void>) {
    if (lock.current) return
    lock.current = true
    setBusy(true)
    setError('')
    try {
      await fn()
    } catch (error) {
      setError(errorText(error))
    } finally {
      lock.current = false
      setBusy(false)
    }
  }
  return { busy, error, run, setError }
}

export function Priority({ value, change }: { value: number; change: (n: number) => void }) {
  return (
    <select aria-label="优先级" value={value} onChange={(e) => change(+e.target.value)}>
      <option value={0}>P0 · 高优</option>
      <option value={1}>P1 · 普通</option>
      <option value={2}>P2 · 后台</option>
    </select>
  )
}
