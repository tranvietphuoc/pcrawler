import { useCallback, useMemo, useRef, useState, type ReactNode } from 'react'
import { AlertCircle, CheckCircle2, Info, X } from 'lucide-react'
import { Button } from './Button'
import { Dialog } from './Dialog'
import {
  ConfirmContext,
  ToastContext,
  type ConfirmOptions,
  type ToastApi,
  type ToastKind,
} from './feedback-context'

interface ToastItem {
  id: number
  kind: ToastKind
  message: string
}

interface PendingConfirm extends ConfirmOptions {
  resolve: (ok: boolean) => void
}

const TOAST_MS = 4500
const ICONS = { success: CheckCircle2, error: AlertCircle, info: Info }

export function FeedbackProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<ToastItem[]>([])
  const [pending, setPending] = useState<PendingConfirm | null>(null)
  const nextId = useRef(1)

  const dismiss = useCallback((id: number) => setToasts((ts) => ts.filter((t) => t.id !== id)), [])

  const toast = useMemo<ToastApi>(() => {
    const show = (kind: ToastKind, message: string) => {
      const id = nextId.current++
      setToasts((ts) => [...ts.slice(-4), { id, kind, message }])
      // errors stay longer: they usually need reading
      window.setTimeout(() => dismiss(id), kind === 'error' ? TOAST_MS * 2 : TOAST_MS)
    }
    return {
      show,
      success: (m) => show('success', m),
      error: (m) => show('error', m),
      info: (m) => show('info', m),
    }
  }, [dismiss])

  const confirm = useCallback(
    (options: ConfirmOptions) => new Promise<boolean>((resolve) => setPending({ ...options, resolve })),
    [],
  )

  const close = (ok: boolean) => {
    pending?.resolve(ok)
    setPending(null)
  }

  return (
    <ToastContext.Provider value={toast}>
      <ConfirmContext.Provider value={confirm}>
        {children}
        <div className="toasts" aria-live="polite">
          {toasts.map((t) => {
            const Icon = ICONS[t.kind]
            return (
              <div key={t.id} className={`toast toast-${t.kind}`}>
                <Icon size={18} />
                <div className="toast-msg">{t.message}</div>
                <button type="button" className="toast-close" onClick={() => dismiss(t.id)} aria-label="Đóng">
                  <X size={14} />
                </button>
              </div>
            )
          })}
        </div>
        {pending && (
          <Dialog
            title={pending.title}
            size="sm"
            onClose={() => close(false)}
            footer={
              <>
                <Button onClick={() => close(false)}>Huỷ</Button>
                <Button variant={pending.danger ? 'danger' : 'primary'} onClick={() => close(true)} autoFocus>
                  {pending.confirmLabel ?? 'Đồng ý'}
                </Button>
              </>
            }
          >
            <p>{pending.message}</p>
          </Dialog>
        )}
      </ConfirmContext.Provider>
    </ToastContext.Provider>
  )
}
