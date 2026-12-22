import type { FlowSettings } from '../../types/flow'
import { NumberInput } from './inputs'

interface SettingsFormProps {
  settings: FlowSettings
  onChange: (settings: FlowSettings) => void
}

export function SettingsForm({ settings, onChange }: SettingsFormProps) {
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
      <p className="muted">Chọn một node trên canvas để cấu hình.</p>
    </div>
  )
}
