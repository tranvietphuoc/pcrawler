import { useState } from 'react'
import { CheckCircle2, Eye, EyeOff, KeyRound, PlugZap, Save, Trash2 } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Dialog } from '../../components/ui/Dialog'
import { Callout } from '../../components/ui/Feedback'
import { Field, Select, Switch, TextInput } from '../../components/ui/form'
import { Section } from '../../components/ui/Section'
import { useToast } from '../../components/ui/feedback-context'
import type { LlmConnection, LlmConnectionBody, LlmModelsResult, LlmProvider, ModelPrice } from '../../types/flow'
import { ModelCombobox } from './ModelCombobox'
import { PricesEditor } from './PricesEditor'
import { forgetModels } from './useLlm'

// Local servers: the base URL is the main setting, not an advanced one
const BASE_URL_PRIMARY = new Set(['ollama', 'lmstudio', 'custom'])

interface ConnectionDialogProps {
  providers: LlmProvider[]
  existing: LlmConnection | null
  onClose: () => void
  onSaved: () => void
}

export function ConnectionDialog({ providers, existing, onClose, onSaved }: ConnectionDialogProps) {
  const toast = useToast()
  const [provider, setProvider] = useState(existing?.provider ?? providers[0]?.key ?? 'openai')
  const [name, setName] = useState(existing?.name ?? '')
  const [baseUrl, setBaseUrl] = useState<string | null>(existing?.base_url ?? null)
  // null = keep the stored key (edit mode); "" = remove; text = replace
  const [apiKey, setApiKey] = useState<string | null>(existing ? null : '')
  const [removeKey, setRemoveKey] = useState(false)
  const [showKey, setShowKey] = useState(false)
  const [defaultModel, setDefaultModel] = useState<string | null>(existing?.default_model ?? null)
  const [prices, setPrices] = useState<Record<string, ModelPrice>>(existing?.prices ?? {})
  const [isDefault, setIsDefault] = useState(existing?.is_default ?? false)
  const [test, setTest] = useState<LlmModelsResult | null>(null)
  const [testing, setTesting] = useState(false)
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const info = providers.find((p) => p.key === provider)
  const providerKeys = providers.map((p) => p.key)
  const keyTyped = apiKey !== null && apiKey !== ''
  const baseUrlPrimary = BASE_URL_PRIMARY.has(provider)

  const baseUrlInput = (
    <TextInput
      label="Base URL"
      type="url"
      mono
      nullable
      value={baseUrl}
      placeholder={info?.default_base_url ?? (provider === 'custom' ? 'http://host:8000/v1' : 'Mặc định của provider')}
      onChange={setBaseUrl}
      hint={info?.default_base_url ? `Để trống để dùng ${info.default_base_url}` : 'Để trống để dùng endpoint chính thức'}
    />
  )

  const runTest = async () => {
    setTesting(true)
    setTest(null)
    const res = await attempt(
      api.testLlm({
        provider,
        base_url: baseUrl,
        api_key: keyTyped ? apiKey : null,
        // Saved connection and no new key typed: the server tests with the stored key
        connection_id: existing && !keyTyped && !removeKey ? existing.id : null,
      }),
    )
    setTesting(false)
    setTest(res.ok ? res.value : { ok: false, models: [], error: res.error })
  }

  const save = async () => {
    if (!name.trim()) {
      setError('Nhập tên kết nối')
      return
    }
    setSaving(true)
    setError(null)
    const body: LlmConnectionBody = {
      name: name.trim(),
      provider,
      base_url: baseUrl?.trim() || null,
      api_key: removeKey ? '' : keyTyped ? apiKey : null,
      default_model: defaultModel?.trim() || null,
      prices,
      is_default: isDefault,
    }
    const res = await attempt(existing ? api.updateLlmConnection(existing.id, body) : api.createLlmConnection(body))
    setSaving(false)
    if (!res.ok) {
      setError(res.error)
      return
    }
    forgetModels(res.value.id)
    toast.success(existing ? 'Đã cập nhật kết nối' : 'Đã thêm kết nối')
    onSaved()
  }

  const keyPlaceholder = existing?.has_api_key && !removeKey ? `Giữ key hiện tại (${existing.api_key_hint ?? '…'})` : info?.needs_api_key ? 'Dán API key' : 'Không bắt buộc'

  return (
    <Dialog
      title={existing ? `Sửa kết nối: ${existing.name}` : 'Thêm kết nối LLM'}
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Huỷ
          </Button>
          <Button variant="primary" icon={Save} loading={saving} onClick={() => void save()}>
            Lưu
          </Button>
        </>
      }
    >
      <div className="stack">
        <Callout tone="info">
          API key được mã hoá trên server và <strong>không bao giờ hiển thị lại</strong>. Khi sửa, để trống ô key để giữ key cũ.
        </Callout>
        <div className="grid grid-2">
          <Select<string>
            label="Provider"
            value={provider}
            options={providerKeys}
            format={(k) => providers.find((p) => p.key === k)?.label ?? k}
            onChange={(k) => {
              setProvider(k)
              setTest(null)
              if (!name.trim() || providers.some((p) => p.label === name)) setName(providers.find((p) => p.key === k)?.label ?? k)
            }}
          />
          <TextInput label="Tên kết nối" value={name} placeholder={info?.label} onChange={(v) => setName(v ?? '')} />
        </div>
        {baseUrlPrimary && baseUrlInput}
        <Field
          label={
            <>
              <KeyRound size={13} /> API key {info && !info.needs_api_key && <span className="muted">(không bắt buộc)</span>}
            </>
          }
          hint={info?.adapter === 'anthropic' ? 'Claude dùng SDK Anthropic chính thức' : 'Dùng chuẩn OpenAI-compatible'}
        >
          <div className="input-group">
            <input
              className="input mono"
              type={showKey ? 'text' : 'password'}
              autoComplete="off"
              value={apiKey ?? ''}
              disabled={removeKey}
              placeholder={keyPlaceholder}
              onChange={(e) => setApiKey(existing && e.target.value === '' ? null : e.target.value)}
            />
            <Button size="sm" icon={showKey ? EyeOff : Eye} title={showKey ? 'Ẩn' : 'Hiện'} onClick={() => setShowKey(!showKey)} />
            {existing?.has_api_key && (
              <Button
                size="sm"
                variant={removeKey ? 'danger' : 'ghost'}
                icon={Trash2}
                onClick={() => {
                  setRemoveKey(!removeKey)
                  setApiKey(null)
                }}
              >
                {removeKey ? 'Sẽ xoá key' : 'Xoá key'}
              </Button>
            )}
          </div>
        </Field>
        <div className="row-gap">
          <Button icon={PlugZap} loading={testing} onClick={() => void runTest()}>
            Kiểm tra kết nối
          </Button>
          {test?.ok && (
            <span className="text-success row-gap">
              <CheckCircle2 size={15} /> Kết nối OK — {test.models.length} model
            </span>
          )}
        </div>
        {test && !test.ok && <Callout tone="danger">{test.error ?? 'Kết nối thất bại'}</Callout>}
        <ModelCombobox
          label="Model mặc định"
          value={defaultModel}
          models={test?.models ?? []}
          onChange={setDefaultModel}
          placeholder={provider === 'anthropic' ? 'claude-opus-5-5' : 'Chọn sau khi kiểm tra kết nối, hoặc gõ tên'}
          hint={test?.ok ? undefined : 'Bấm "Kiểm tra kết nối" để tải danh sách model'}
        />
        <Switch label="Kết nối mặc định" hint="Node LLM Extract không chọn kết nối sẽ dùng kết nối này" checked={isDefault} onChange={setIsDefault} />
        <Section title="Giá token (để tính chi phí)" defaultOpen={Object.keys(prices).length > 0}>
          <p className="field-hint block">
            Giá không được cài sẵn vì thay đổi theo thời gian — nhập theo trang bảng giá của provider (USD / 1 triệu token). Model không có giá sẽ vẫn được đếm token nhưng chi phí hiện "chưa có giá".
          </p>
          <PricesEditor value={prices} onChange={setPrices} suggestedModel={defaultModel} />
        </Section>
        {!baseUrlPrimary && (
          <Section title="Nâng cao" defaultOpen={Boolean(existing?.base_url)}>
            {baseUrlInput}
          </Section>
        )}
        {error && <Callout tone="danger">{error}</Callout>}
      </div>
    </Dialog>
  )
}
