import { useState } from 'react'
import { Bot, Pencil, Plus, Star, Trash2 } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Badge } from '../../components/ui/Badge'
import { Button } from '../../components/ui/Button'
import { EmptyState, SkeletonRows } from '../../components/ui/Feedback'
import { useConfirm, useToast } from '../../components/ui/feedback-context'
import type { LlmConnection, LlmConnectionBody } from '../../types/flow'
import { ConnectionDialog } from './ConnectionDialog'
import { forgetModels, providerLabel, useLlmConnections, useLlmProviders } from './useLlm'

function bodyOf(c: LlmConnection, patch: Partial<LlmConnectionBody>): LlmConnectionBody {
  return {
    name: c.name,
    provider: c.provider,
    base_url: c.base_url,
    api_key: null, // keep stored key
    default_model: c.default_model,
    prices: c.prices,
    is_default: c.is_default,
    ...patch,
  }
}

export function ConnectionsSection() {
  const toast = useToast()
  const confirm = useConfirm()
  const providers = useLlmProviders()
  const { connections, error, reload } = useLlmConnections()
  const [editing, setEditing] = useState<LlmConnection | 'new' | null>(null)

  const makeDefault = async (c: LlmConnection) => {
    const res = await attempt(api.updateLlmConnection(c.id, bodyOf(c, { is_default: true })))
    if (res.ok) {
      toast.success(`"${c.name}" là kết nối mặc định`)
      await reload()
    } else toast.error(res.error)
  }

  const remove = async (c: LlmConnection) => {
    const ok = await confirm({
      title: 'Xoá kết nối?',
      message: `Xoá "${c.name}" và API key đã lưu. Node LLM đang chọn kết nối này sẽ lỗi khi chạy.`,
      confirmLabel: 'Xoá',
      danger: true,
    })
    if (!ok) return
    const res = await attempt(api.deleteLlmConnection(c.id))
    if (!res.ok) {
      toast.error(res.error)
      return
    }
    forgetModels(c.id)
    toast.success('Đã xoá kết nối')
    await reload()
  }

  return (
    <div className="stack">
      <div className="toolbar-row">
        <p className="muted">
          Kết nối tới OpenAI, Claude, Grok, Gemini, Groq, DeepSeek, OpenRouter hoặc model chạy local (Ollama, LM Studio). API key được mã hoá trên server.
        </p>
        <div className="grow" />
        <Button variant="primary" icon={Plus} disabled={!providers} onClick={() => setEditing('new')}>
          Thêm kết nối
        </Button>
      </div>
      {error && <p className="text-danger">{error}</p>}
      {connections === null ? (
        <SkeletonRows rows={2} />
      ) : connections.length === 0 ? (
        <EmptyState icon={Bot} title="Chưa có kết nối LLM" action={<Button variant="primary" icon={Plus} disabled={!providers} onClick={() => setEditing('new')}>Thêm kết nối</Button>}>
          Chỉ cần chọn provider, dán API key và bấm kiểm tra để lấy danh sách model.
        </EmptyState>
      ) : (
        <table className="list-table">
          <thead>
            <tr>
              <th>Tên</th>
              <th>Provider</th>
              <th>API key</th>
              <th>Model mặc định</th>
              <th>Giá</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {connections.map((c) => (
              <tr key={c.id}>
                <td>
                  <span className="row-gap">
                    {c.is_default && <Star size={14} className="text-warning" fill="currentColor" aria-label="Mặc định" />}
                    <strong>{c.name}</strong>
                  </span>
                </td>
                <td>
                  <Badge tone={c.provider === 'anthropic' ? 'accent' : 'neutral'}>{providerLabel(providers, c.provider)}</Badge>
                </td>
                <td className="mono">{c.has_api_key ? c.api_key_hint : <span className="muted">không có</span>}</td>
                <td className="mono">{c.default_model ?? <span className="muted">chưa chọn</span>}</td>
                <td>{Object.keys(c.prices).length ? `${Object.keys(c.prices).length} model` : <span className="muted">chưa có</span>}</td>
                <td className="row-actions">
                  {!c.is_default && <Button size="sm" variant="ghost" icon={Star} title="Đặt làm mặc định" onClick={() => void makeDefault(c)} />}
                  <Button size="sm" variant="ghost" icon={Pencil} title="Sửa" onClick={() => setEditing(c)} />
                  <Button size="sm" variant="ghost" icon={Trash2} title="Xoá" onClick={() => void remove(c)} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {editing && providers && (
        <ConnectionDialog
          providers={providers}
          existing={editing === 'new' ? null : editing}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null)
            void reload()
          }}
        />
      )}
    </div>
  )
}
