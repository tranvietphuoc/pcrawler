import type { FlowSettings } from '../../types/flow'
import { NumberInput, type PickFn } from './inputs'
import { NotifyForm } from './NotifyForm'
import { ScheduleForm, type ScheduleValue } from './ScheduleForm'
import { SessionForm } from './SessionForm'

interface SettingsFormProps {
  settings: FlowSettings
  onChange: (settings: FlowSettings) => void
  schedule: ScheduleValue
  timezone: string | null
  onScheduleChange: (value: ScheduleValue) => void
  secrets: string[]
  pick: PickFn
}

export function SettingsForm({
  settings,
  onChange,
  schedule,
  timezone,
  onScheduleChange,
  secrets,
  pick,
}: SettingsFormProps) {
  return (
    <div className="panel-body">
      <div className="panel-title">
        <strong>Cài đặt flow</strong>
      </div>
      <NumberInput
        label="Số request đồng thời"
        value={settings.max_concurrent}
        min={1}
        max={50}
        onChange={(v) => onChange({ ...settings, max_concurrent: v ?? 1 })}
      />
      <NumberInput
        label="Giới hạn số bản ghi"
        value={settings.max_items}
        min={1}
        nullable
        hint="Để trống = không giới hạn"
        onChange={(max_items) => onChange({ ...settings, max_items })}
      />
      <NumberInput
        label="Delay giữa các lần tải (ms)"
        value={settings.delay_ms}
        min={0}
        max={60000}
        onChange={(v) => onChange({ ...settings, delay_ms: v ?? 0 })}
      />
      <ScheduleForm value={schedule} timezone={timezone} onChange={onScheduleChange} />
      <SessionForm
        value={settings.session}
        secrets={secrets}
        pick={pick}
        onChange={(session) => onChange({ ...settings, session })}
      />
      <NotifyForm value={settings.notify} onChange={(notify) => onChange({ ...settings, notify })} />
      <p className="muted">Chọn một node trên canvas để cấu hình.</p>
    </div>
  )
}
