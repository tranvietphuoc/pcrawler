import { lazy, Suspense, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { KeyRound, Moon, Save, Sun } from 'lucide-react'
import { API_KEY_STORAGE, api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Section } from '../../components/ui/Section'
import { Tabs } from '../../components/ui/Tabs'
import { SkeletonRows } from '../../components/ui/Feedback'
import { Grid, NumberInput, Segmented, TextInput } from '../../components/ui/form'
import { useToast } from '../../components/ui/feedback-context'
import { DEFAULT_PREVIEW_LIMITS } from '../../lib/defaults'
import { loadPreviewLimits, savePreviewLimits, useTheme, type Theme } from '../../lib/prefs'
import type { PreviewLimits } from '../../types/flow'

const ConnectionsSection = lazy(() => import('../llm/ConnectionsSection').then((m) => ({ default: m.ConnectionsSection })))
const UsageView = lazy(() => import('../llm/UsageView').then((m) => ({ default: m.UsageView })))

type SettingsTab = 'general' | 'llm' | 'usage'
const TABS = [
  { key: 'general', label: 'Chung' },
  { key: 'llm', label: 'Kết nối LLM' },
  { key: 'usage', label: 'Sử dụng LLM' },
] as const satisfies ReadonlyArray<{ key: SettingsTab; label: string }>

function isTab(value: string | null): value is SettingsTab {
  return TABS.some((t) => t.key === value)
}

export function SettingsPage() {
  const [params, setParams] = useSearchParams()
  const raw = params.get('tab')
  const tab: SettingsTab = isTab(raw) ? raw : 'general'

  return (
    <div className={`page ${tab === 'general' ? 'narrow' : ''}`}>
      <div className="page-head">
        <div>
          <h1>Cài đặt</h1>
          <p className="muted">
            {tab === 'general'
              ? 'Lưu trên trình duyệt này'
              : tab === 'llm'
                ? 'Kết nối provider LLM — lưu trên server'
                : 'Token và chi phí LLM theo model, theo ngày'}
          </p>
        </div>
      </div>
      <Tabs<SettingsTab> items={TABS} value={tab} onChange={(t) => setParams(t === 'general' ? {} : { tab: t })} />
      <div className="settings-tab-body">
        {tab === 'general' && <GeneralSettings />}
        <Suspense fallback={<SkeletonRows rows={3} />}>
          {tab === 'llm' && (
            <div className="settings-card">
              <ConnectionsSection />
            </div>
          )}
          {tab === 'usage' && (
            <div className="settings-card">
              <UsageView />
            </div>
          )}
        </Suspense>
      </div>
    </div>
  )
}

function GeneralSettings() {
  const toast = useToast()
  const [theme, setTheme] = useTheme()
  const [apiKey, setApiKey] = useState(localStorage.getItem(API_KEY_STORAGE) ?? '')
  const [limits, setLimits] = useState<PreviewLimits>(loadPreviewLimits)

  const saveKey = async () => {
    if (apiKey.trim()) localStorage.setItem(API_KEY_STORAGE, apiKey.trim())
    else localStorage.removeItem(API_KEY_STORAGE)
    const res = await attempt(api.listFlows())
    if (res.ok) toast.success('Đã lưu API key — kết nối OK')
    else toast.error(`Đã lưu, nhưng gọi API lỗi: ${res.error}`)
  }

  return (
    <div className="stack">
      <div className="settings-card">
        <Section title="Kết nối API">
          <TextInput
            label="API key (X-API-Key)"
            type="password"
            value={apiKey}
            onChange={(v) => setApiKey(v ?? '')}
            hint="Giá trị PCRAWLER_API_KEY trên server. Để trống nếu server không bật xác thực."
          />
          <div>
            <Button variant="primary" icon={KeyRound} onClick={() => void saveKey()}>
              Lưu và kiểm tra
            </Button>
          </div>
        </Section>
      </div>
      <div className="settings-card">
        <Section title="Giao diện">
          <Segmented<Theme>
            label="Chủ đề"
            value={theme}
            options={['light', 'dark']}
            format={(t) => (t === 'light' ? 'Sáng' : 'Tối')}
            onChange={setTheme}
          />
          <div className="theme-preview">{theme === 'light' ? <Sun size={16} /> : <Moon size={16} />}</div>
        </Section>
      </div>
      <div className="settings-card">
        <Section title="Giới hạn Preview mặc định" description="Preview chạy flow thật nhưng giới hạn nhỏ và không ghi DB.">
          <Grid>
            <NumberInput label="Số URL đầu vào" value={limits.max_start_urls} min={1} max={10} onChange={(v) => setLimits({ ...limits, max_start_urls: v ?? 1 })} />
            <NumberInput label="Số trang mỗi phân trang" value={limits.max_pages} min={1} max={5} onChange={(v) => setLimits({ ...limits, max_pages: v ?? 1 })} />
            <NumberInput label="Số link follow" value={limits.max_follow} min={1} max={20} onChange={(v) => setLimits({ ...limits, max_follow: v ?? 1 })} />
            <NumberInput label="Số bản ghi tối đa" value={limits.max_records} min={1} max={200} onChange={(v) => setLimits({ ...limits, max_records: v ?? 1 })} />
          </Grid>
          <div className="row-gap">
            <Button
              variant="primary"
              icon={Save}
              onClick={() => {
                savePreviewLimits(limits)
                toast.success('Đã lưu giới hạn Preview')
              }}
            >
              Lưu
            </Button>
            <Button variant="ghost" onClick={() => setLimits({ ...DEFAULT_PREVIEW_LIMITS })}>
              Mặc định
            </Button>
          </div>
        </Section>
      </div>
    </div>
  )
}
