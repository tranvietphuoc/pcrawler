import { useState } from 'react'
import { api, attempt } from '../../api/client'
import { NOTIFY_EVENTS, type NotifyConfig, type NotifyEvent } from '../../types/flow'
import { defaultNotify } from '../../lib/defaults'
import { Checkbox, TextInput } from './inputs'

interface NotifyFormProps {
  value: NotifyConfig | null
  onChange: (value: NotifyConfig | null) => void
}

const EVENT_LABELS: Record<NotifyEvent, string> = {
  failed: 'Khi chạy lỗi',
  completed: 'Khi chạy xong',
  no_records: 'Khi không lấy được bản ghi nào',
}

export function NotifyForm({ value, onChange }: NotifyFormProps) {
  const [testing, setTesting] = useState(false)
  const [result, setResult] = useState<{ ok: boolean; text: string } | null>(null)

  const sendTest = async (url: string) => {
    setTesting(true)
    setResult(null)
    const res = await attempt(api.notifyTest(url))
    setTesting(false)
    if (!res.ok) {
      setResult({ ok: false, text: res.error })
    } else if (res.value.ok) {
      setResult({ ok: true, text: `Đã gửi (HTTP ${res.value.status_code ?? '?'})` })
    } else {
      setResult({ ok: false, text: res.value.error ?? `HTTP ${res.value.status_code ?? '?'}` })
    }
  }

  const validUrl = value !== null && /^https?:\/\//.test(value.webhook_url)

  return (
    <>
      <div className="section-title">Thông báo</div>
      <Checkbox label="Gửi webhook khi có sự kiện" checked={value !== null} onChange={(on) => onChange(on ? defaultNotify() : null)} />
      {value && (
        <>
          <TextInput
            label="Webhook URL"
            value={value.webhook_url}
            placeholder="https://hooks.slack.com/services/..."
            hint="Payload JSON có trường `text` (tương thích Slack)"
            onChange={(webhook_url) => onChange({ ...value, webhook_url: webhook_url ?? '' })}
          />
          {NOTIFY_EVENTS.map((event) => (
            <Checkbox
              key={event}
              label={EVENT_LABELS[event]}
              checked={value.on.includes(event)}
              onChange={(on) =>
                onChange({ ...value, on: on ? [...value.on, event] : value.on.filter((e) => e !== event) })
              }
            />
          ))}
          <button disabled={!validUrl || testing} onClick={() => void sendTest(value.webhook_url)}>
            {testing ? 'Đang gửi…' : 'Gửi thử'}
          </button>
          {result && <p className={result.ok ? 'muted' : 'warn'}>{result.text}</p>}
        </>
      )}
    </>
  )
}
