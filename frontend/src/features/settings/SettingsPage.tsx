import { useState } from 'react'
import { KeyRound, Moon, Save, Sun } from 'lucide-react'
import { API_KEY_STORAGE, api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Section } from '../../components/ui/Section'
import { Grid, NumberInput, Segmented, TextInput } from '../../components/ui/form'
import { useToast } from '../../components/ui/feedback-context'
import { DEFAULT_PREVIEW_LIMITS } from '../../lib/defaults'
import { loadPreviewLimits, savePreviewLimits, useTheme, type Theme } from '../../lib/prefs'
import type { PreviewLimits } from '../../types/flow'

export function SettingsPage() {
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
    <div className="page narrow">
      <div className="page-head">
        <div>
          <h1>Cài đặt</h1>
          <p className="muted">Lưu trên trình duyệt này</p>
        </div>
      </div>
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
