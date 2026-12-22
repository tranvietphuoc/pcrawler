import { useState } from 'react'
import { Copy, Send } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Callout } from '../../components/ui/Feedback'
import { Section } from '../../components/ui/Section'
import { Tabs } from '../../components/ui/Tabs'
import { useToast } from '../../components/ui/feedback-context'
import {
  Checkbox,
  Field,
  Grid,
  KeyValueEditor,
  NumberInput,
  Select,
  SelectorInput,
  Switch,
  TextArea,
  TextInput,
  removeAt,
  replaceAt,
  type PickFn,
} from '../../components/ui/form'
import { CRON_PRESETS, describeCron } from '../../lib/cron'
import { defaultNotify, defaultSession } from '../../lib/defaults'
import {
  NOTIFY_EVENTS,
  type BrowserAction,
  type FlowSettings,
  type NotifyConfig,
  type NotifyEvent,
  type SessionConfig,
} from '../../types/flow'
import { ActionsEditor, AddButton, ItemCard } from './forms/common'

export interface ScheduleValue {
  schedule: string | null
  schedule_enabled: boolean
}

export interface FlowInfo {
  name: string
  description: string | null
}

interface FlowSettingsPanelProps {
  info: FlowInfo
  onInfoChange: (info: FlowInfo) => void
  settings: FlowSettings
  onChange: (settings: FlowSettings) => void
  schedule: ScheduleValue
  onScheduleChange: (value: ScheduleValue) => void
  timezone: string | null
  secrets: string[]
  pick: PickFn
}

type Tab = 'general' | 'schedule' | 'session' | 'notify'

export function FlowSettingsPanel(props: FlowSettingsPanelProps) {
  const [tab, setTab] = useState<Tab>('general')
  const { settings, onChange } = props
  return (
    <div className="inspector-body">
      <Tabs<Tab>
        size="sm"
        value={tab}
        onChange={setTab}
        items={[
          { key: 'general', label: 'Chung' },
          { key: 'schedule', label: 'Lịch chạy' },
          { key: 'session', label: 'Đăng nhập' },
          { key: 'notify', label: 'Thông báo' },
        ]}
      />
      <div className="inspector-scroll">
        {tab === 'general' && (
          <>
            <Section title="Thông tin">
              <TextInput label="Tên flow" value={props.info.name} onChange={(name) => props.onInfoChange({ ...props.info, name: name ?? '' })} />
              <TextArea label="Mô tả" value={props.info.description} nullable rows={3} onChange={(description) => props.onInfoChange({ ...props.info, description })} />
            </Section>
            <Section title="Hiệu năng & giới hạn">
              <Grid>
                <NumberInput label="Request đồng thời" value={settings.max_concurrent} min={1} max={50} onChange={(v) => onChange({ ...settings, max_concurrent: v ?? 1 })} />
                <NumberInput label="Delay giữa lần tải (ms)" value={settings.delay_ms} min={0} max={60000} onChange={(v) => onChange({ ...settings, delay_ms: v ?? 0 })} />
              </Grid>
              <NumberInput
                label="Dừng sau N bản ghi"
                value={settings.max_items}
                min={1}
                nullable
                placeholder="không giới hạn"
                onChange={(max_items) => onChange({ ...settings, max_items })}
              />
            </Section>
          </>
        )}
        {tab === 'schedule' && <ScheduleForm value={props.schedule} timezone={props.timezone} onChange={props.onScheduleChange} />}
        {tab === 'session' && (
          <SessionForm value={settings.session} secrets={props.secrets} pick={props.pick} onChange={(session) => onChange({ ...settings, session })} />
        )}
        {tab === 'notify' && <NotifyForm value={settings.notify} onChange={(notify) => onChange({ ...settings, notify })} />}
      </div>
    </div>
  )
}

// ----------------------------------------------------------------- schedule

const CUSTOM = 'custom'

function ScheduleForm({ value, timezone, onChange }: { value: ScheduleValue; timezone: string | null; onChange: (v: ScheduleValue) => void }) {
  const cron = value.schedule ?? ''
  const preset = CRON_PRESETS.find((p) => p.value === cron.trim())?.value ?? CUSTOM
  const description = cron ? describeCron(cron) : null
  const options = [...CRON_PRESETS.map((p) => p.value), CUSTOM]
  const labelOf = (v: string) => CRON_PRESETS.find((p) => p.value === v)?.label ?? 'Tùy chỉnh'
  return (
    <Section title="Chạy theo lịch">
      <Switch
        label="Bật lịch chạy"
        checked={value.schedule_enabled}
        onChange={(schedule_enabled) =>
          onChange({ schedule_enabled, schedule: schedule_enabled && !value.schedule ? CRON_PRESETS[1].value : value.schedule })
        }
      />
      <Select label="Mẫu" value={preset} options={options} format={labelOf} onChange={(v) => onChange({ ...value, schedule: v === CUSTOM ? cron : v })} />
      <TextInput
        label="Cron (phút giờ ngày tháng thứ)"
        value={value.schedule}
        nullable
        mono
        placeholder="0 2 * * *"
        onChange={(schedule) => onChange({ ...value, schedule })}
        hint={[description ?? (cron ? 'Biểu thức tùy chỉnh' : null), timezone ? `Múi giờ: ${timezone}` : null].filter(Boolean).join(' · ')}
      />
      <p className="field-hint">Lượt chạy theo lịch sẽ bỏ qua nếu lần chạy trước chưa xong.</p>
    </Section>
  )
}

// ------------------------------------------------------------------ session

const secretRef = (name: string) => `{{secret:${name}}}`

function rawSecretWarning(action: BrowserAction): string | null {
  const looksLikePassword = action.type === 'type' && (action.selector ?? '').toLowerCase().includes('pass')
  if (looksLikePassword && action.value && !action.value.includes('{{secret:')) {
    return 'Mật khẩu đang lưu dạng plain text trong flow — nên dùng {{secret:NAME}}'
  }
  return null
}

function SessionForm({ value, onChange, secrets, pick }: { value: SessionConfig | null; onChange: (v: SessionConfig | null) => void; secrets: string[]; pick: PickFn }) {
  const toast = useToast()
  const copy = (name: string) => {
    void navigator.clipboard?.writeText(secretRef(name)).then(() => toast.success(`Đã copy ${secretRef(name)}`))
  }
  return (
    <>
      <Section title="Session">
        <Switch
          label="Crawl có đăng nhập"
          hint="Login một lần mỗi lượt chạy; cookie và header áp cho mọi request"
          checked={value !== null}
          onChange={(on) => onChange(on ? defaultSession() : null)}
        />
      </Section>
      {value && (
        <>
          <Section title="Secret">
            <p className="field-hint">
              Dùng <code>{'{{secret:NAME}}'}</code> — giá trị lấy từ biến môi trường <code>FLOW_SECRET_NAME</code> trên server, không lưu vào flow.
            </p>
            {secrets.length > 0 ? (
              <div className="chips">
                {secrets.map((name) => (
                  <button type="button" key={name} className="chip" title="Copy placeholder" onClick={() => copy(name)}>
                    <Copy size={12} /> {name}
                  </button>
                ))}
              </div>
            ) : (
              <Callout>Server chưa khai báo secret nào.</Callout>
            )}
          </Section>
          <Section title="Đăng nhập bằng trình duyệt">
            <TextInput label="Login URL" value={value.login_url} nullable mono placeholder="https://site.com/login" onChange={(login_url) => onChange({ ...value, login_url })} />
            <Field label="Thao tác đăng nhập" group>
              <ActionsEditor actions={value.actions} pick={pick} validateValue={rawSecretWarning} onChange={(actions) => onChange({ ...value, actions })} />
            </Field>
            <SelectorInput
              label="Selector xác nhận đã đăng nhập"
              value={value.success_selector}
              nullable
              pick={pick}
              hint="Không thấy phần tử này sau khi login → dừng lượt chạy"
              onChange={(success_selector) => onChange({ ...value, success_selector })}
            />
          </Section>
          <Section
            title="Cookies"
            defaultOpen={value.cookies.length > 0}
            actions={<AddButton onClick={() => onChange({ ...value, cookies: [...value.cookies, { name: '', value: '', domain: '', path: '/' }] })}>Thêm</AddButton>}
          >
            <div className="stack-sm">
              {value.cookies.map((cookie, i) => (
                <ItemCard
                  key={i}
                  title={cookie.name || 'cookie'}
                  index={i}
                  count={value.cookies.length}
                  onMove={() => undefined}
                  onRemove={() => onChange({ ...value, cookies: removeAt(value.cookies, i) })}
                >
                  <Grid>
                    <TextInput label="Tên" value={cookie.name} mono onChange={(name) => onChange({ ...value, cookies: replaceAt(value.cookies, i, { ...cookie, name: name ?? '' }) })} />
                    <TextInput label="Domain" value={cookie.domain} mono placeholder=".site.com" onChange={(domain) => onChange({ ...value, cookies: replaceAt(value.cookies, i, { ...cookie, domain: domain ?? '' }) })} />
                    <TextInput label="Giá trị" value={cookie.value} mono placeholder="{{secret:SESSION}}" onChange={(v) => onChange({ ...value, cookies: replaceAt(value.cookies, i, { ...cookie, value: v ?? '' }) })} />
                    <TextInput label="Path" value={cookie.path} mono onChange={(path) => onChange({ ...value, cookies: replaceAt(value.cookies, i, { ...cookie, path: path ?? '/' }) })} />
                  </Grid>
                </ItemCard>
              ))}
            </div>
          </Section>
          <Section title="Headers" defaultOpen={Object.keys(value.headers).length > 0}>
            <KeyValueEditor label="Header gửi kèm" value={value.headers} valuePlaceholder="Bearer {{secret:API_TOKEN}}" onChange={(headers) => onChange({ ...value, headers })} />
          </Section>
        </>
      )}
    </>
  )
}

// ------------------------------------------------------------------- notify

const EVENT_LABELS: Record<NotifyEvent, string> = {
  failed: 'Khi chạy lỗi',
  completed: 'Khi chạy xong',
  no_records: 'Khi không lấy được bản ghi nào',
}

function NotifyForm({ value, onChange }: { value: NotifyConfig | null; onChange: (v: NotifyConfig | null) => void }) {
  const toast = useToast()
  const [testing, setTesting] = useState(false)
  const validUrl = value !== null && /^https?:\/\/.+/.test(value.webhook_url)

  const sendTest = async (url: string) => {
    setTesting(true)
    const res = await attempt(api.notifyTest(url))
    setTesting(false)
    if (!res.ok) toast.error(res.error)
    else if (res.value.ok) toast.success(`Đã gửi (HTTP ${res.value.status_code ?? '?'})`)
    else toast.error(res.value.error ?? `HTTP ${res.value.status_code ?? '?'}`)
  }

  return (
    <Section title="Webhook thông báo">
      <Switch label="Gửi thông báo" hint="Payload JSON có trường `text` (tương thích Slack/Discord)" checked={value !== null} onChange={(on) => onChange(on ? defaultNotify() : null)} />
      {value && (
        <>
          <TextInput
            label="Webhook URL"
            value={value.webhook_url}
            mono
            placeholder="https://hooks.slack.com/services/..."
            error={value.webhook_url && !validUrl ? 'Cần URL http(s)' : null}
            onChange={(webhook_url) => onChange({ ...value, webhook_url: webhook_url ?? '' })}
          />
          <Field label="Gửi khi" group>
            <div className="stack-xs">
              {NOTIFY_EVENTS.map((event) => (
                <Checkbox
                  key={event}
                  label={EVENT_LABELS[event]}
                  checked={value.on.includes(event)}
                  onChange={(on) => onChange({ ...value, on: on ? [...value.on, event] : value.on.filter((e) => e !== event) })}
                />
              ))}
            </div>
          </Field>
          <Button icon={Send} disabled={!validUrl} loading={testing} onClick={() => void sendTest(value.webhook_url)}>
            Gửi thử
          </Button>
        </>
      )}
    </Section>
  )
}
