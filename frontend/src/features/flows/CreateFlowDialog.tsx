import { useEffect, useState } from 'react'
import { FilePlus2, LayoutTemplate } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Dialog } from '../../components/ui/Dialog'
import { Callout, Skeleton } from '../../components/ui/Feedback'
import { TextArea, TextInput } from '../../components/ui/form'
import { NODE_META, emptyDefinition } from '../../lib/defaults'
import type { FlowTemplate, FlowUpsert } from '../../types/flow'

interface CreateFlowDialogProps {
  onClose: () => void
  onCreate: (body: FlowUpsert) => Promise<void>
}

const BLANK = '__blank__'

export function CreateFlowDialog({ onClose, onCreate }: CreateFlowDialogProps) {
  const [templates, setTemplates] = useState<FlowTemplate[] | null>(null)
  const [templateError, setTemplateError] = useState<string | null>(null)
  const [choice, setChoice] = useState<string>(BLANK)
  const [name, setName] = useState('')
  const [description, setDescription] = useState<string | null>(null)
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    void attempt(api.templates()).then((res) => {
      if (res.ok) setTemplates(res.value)
      else {
        setTemplates([])
        setTemplateError(res.error)
      }
    })
  }, [])

  const template = templates?.find((t) => t.key === choice) ?? null

  const submit = async () => {
    setBusy(true)
    await onCreate({
      name: name.trim() || template?.name || 'Flow mới',
      description: description ?? template?.description ?? null,
      definition: template ? template.definition : emptyDefinition(),
      schedule: null,
      schedule_enabled: false,
    })
    setBusy(false)
  }

  return (
    <Dialog
      title="Tạo flow"
      size="lg"
      onClose={onClose}
      footer={
        <>
          <Button onClick={onClose}>Huỷ</Button>
          <Button variant="primary" loading={busy} onClick={() => void submit()}>
            Tạo và mở editor
          </Button>
        </>
      }
    >
      <div className="stack">
        <div className="grid grid-2">
          <TextInput label="Tên flow" value={name} placeholder={template?.name ?? 'Crawler sản phẩm ABC'} onChange={(v) => setName(v ?? '')} />
          <TextArea label="Mô tả" value={description} nullable rows={1} onChange={setDescription} />
        </div>
        <div className="field-label">Bắt đầu từ</div>
        {templateError && <Callout tone="warning">Không tải được mẫu: {templateError}</Callout>}
        <div className="template-grid">
          <button type="button" className={`template-card ${choice === BLANK ? 'active' : ''}`} onClick={() => setChoice(BLANK)}>
            <FilePlus2 size={20} />
            <strong>Flow trống</strong>
            <span>Start → Fetch, tự cấu hình phần còn lại</span>
          </button>
          {templates === null &&
            Array.from({ length: 3 }, (_, i) => (
              <div key={i} className="template-card">
                <Skeleton height={80} />
              </div>
            ))}
          {templates?.map((t) => (
            <button type="button" key={t.key} className={`template-card ${choice === t.key ? 'active' : ''}`} onClick={() => setChoice(t.key)}>
              <LayoutTemplate size={20} />
              <strong>{t.name}</strong>
              {t.description && <span>{t.description}</span>}
              <span className="template-nodes">
                {t.definition.nodes.map((n) => (
                  <span key={n.id} className="dot" style={{ background: NODE_META[n.type]?.color }} title={NODE_META[n.type]?.title} />
                ))}
              </span>
            </button>
          ))}
        </div>
      </div>
    </Dialog>
  )
}
