import { CRON_PRESETS, describeCron } from '../../lib/cron'
import { Checkbox, Select, TextInput } from './inputs'

export interface ScheduleValue {
  schedule: string | null
  schedule_enabled: boolean
}

interface ScheduleFormProps {
  value: ScheduleValue
  timezone: string | null
  onChange: (value: ScheduleValue) => void
}

const CUSTOM = 'custom'

export function ScheduleForm({ value, timezone, onChange }: ScheduleFormProps) {
  const cron = value.schedule ?? ''
  const preset = CRON_PRESETS.find((p) => p.value === cron.trim())?.value ?? CUSTOM
  const description = cron ? describeCron(cron) : null
  const options = [...CRON_PRESETS.map((p) => p.value), CUSTOM] as const
  const labelOf = (v: string) => CRON_PRESETS.find((p) => p.value === v)?.label ?? 'Tùy chỉnh'

  return (
    <>
      <div className="section-title">Lịch chạy</div>
      <Checkbox
        label="Bật chạy theo lịch"
        checked={value.schedule_enabled}
        onChange={(schedule_enabled) =>
          onChange({ schedule_enabled, schedule: schedule_enabled && !value.schedule ? CRON_PRESETS[1].value : value.schedule })
        }
      />
      <Select
        label="Mẫu"
        value={preset}
        options={options}
        format={labelOf}
        onChange={(v) => onChange({ ...value, schedule: v === CUSTOM ? cron : v })}
      />
      <TextInput
        label="Cron (phút giờ ngày tháng thứ)"
        value={value.schedule}
        nullable
        placeholder="0 2 * * *"
        hint={[description ?? (cron ? 'Biểu thức tùy chỉnh' : null), timezone ? `Múi giờ: ${timezone}` : null]
          .filter(Boolean)
          .join(' · ')}
        onChange={(schedule) => onChange({ ...value, schedule })}
      />
    </>
  )
}
