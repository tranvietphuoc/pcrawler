import type { ReactNode } from 'react'

export type Tone = 'neutral' | 'info' | 'success' | 'warning' | 'danger' | 'accent'

export function Badge({ tone = 'neutral', children, title }: { tone?: Tone; children: ReactNode; title?: string }) {
  return (
    <span className={`badge badge-${tone}`} title={title}>
      {children}
    </span>
  )
}

const STATUS_TONE: Record<string, Tone> = {
  queued: 'info',
  pending: 'info',
  running: 'accent',
  completed: 'success',
  completed_with_errors: 'warning',
  failed: 'danger',
  cancelled: 'neutral',
}

const STATUS_LABEL: Record<string, string> = {
  queued: 'Chờ chạy',
  pending: 'Chờ',
  running: 'Đang chạy',
  completed: 'Hoàn tất',
  completed_with_errors: 'Xong, có lỗi',
  failed: 'Lỗi',
  cancelled: 'Đã huỷ',
}

export function StatusBadge({ status }: { status: string }) {
  return <Badge tone={STATUS_TONE[status] ?? 'neutral'}>{STATUS_LABEL[status] ?? status}</Badge>
}
