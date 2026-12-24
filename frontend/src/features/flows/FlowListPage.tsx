import { useCallback, useEffect, useRef, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { Clock, Copy, FileJson, FolderOpen, Plus, Search, Trash2, Upload, Workflow } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Badge, StatusBadge } from '../../components/ui/Badge'
import { Button } from '../../components/ui/Button'
import { EmptyState, SkeletonRows } from '../../components/ui/Feedback'
import { useConfirm, useToast } from '../../components/ui/feedback-context'
import { downloadJson } from '../../lib/files'
import type { ExecutionSummary, FlowSummary, FlowUpsert } from '../../types/flow'
import { CreateFlowDialog } from './CreateFlowDialog'

function isFlowUpsert(v: object): v is FlowUpsert {
  const o = v as Partial<FlowUpsert>
  return typeof o.name === 'string' && typeof o.definition === 'object' && o.definition !== null && Array.isArray(o.definition.nodes)
}

function LastRun({ flowId }: { flowId: number }) {
  const [run, setRun] = useState<ExecutionSummary | null | undefined>(undefined)
  useEffect(() => {
    let cancelled = false
    void attempt(api.listExecutions(flowId)).then((res) => {
      if (!cancelled) setRun(res.ok ? (res.value[0] ?? null) : null)
    })
    return () => {
      cancelled = true
    }
  }, [flowId])
  if (run === undefined) return <span className="skeleton inline" style={{ width: 70, height: 18 }} />
  if (run === null) return <span className="muted small">Chưa chạy</span>
  return (
    <span className="last-run">
      <StatusBadge status={run.status} />
      {run.started_at && <span className="muted small">{new Date(run.started_at).toLocaleString()}</span>}
    </span>
  )
}

export function FlowListPage() {
  const navigate = useNavigate()
  const toast = useToast()
  const confirm = useConfirm()
  const [flows, setFlows] = useState<FlowSummary[] | null>(null)
  const [q, setQ] = useState('')
  const [creating, setCreating] = useState(false)
  const fileInput = useRef<HTMLInputElement>(null)

  const reload = useCallback(async () => {
    const res = await attempt(api.listFlows())
    if (res.ok) setFlows(res.value)
    else {
      setFlows([])
      toast.error(res.error)
    }
  }, [toast])

  useEffect(() => {
    void reload()
  }, [reload])

  const createFrom = async (body: FlowUpsert) => {
    const res = await attempt(api.createFlow(body))
    if (!res.ok) {
      toast.error(res.error)
      return
    }
    navigate(`/flows/${res.value.id}`)
  }

  const duplicate = async (flow: FlowSummary) => {
    const full = await attempt(api.getFlow(flow.id))
    if (!full.ok) return toast.error(full.error)
    const res = await attempt(
      api.createFlow({
        name: `${flow.name} (bản sao)`,
        description: full.value.description,
        definition: full.value.definition,
        schedule: full.value.schedule,
        schedule_enabled: false,
      }),
    )
    if (res.ok) {
      toast.success('Đã nhân bản flow')
      void reload()
    } else toast.error(res.error)
  }

  const exportJson = async (flow: FlowSummary) => {
    const res = await attempt(api.getFlow(flow.id))
    if (!res.ok) return toast.error(res.error)
    const { name, description, definition, schedule, schedule_enabled } = res.value
    downloadJson(`${name}.json`, { name, description, definition, schedule, schedule_enabled })
  }

  const remove = async (flow: FlowSummary) => {
    const ok = await confirm({
      title: 'Xoá flow',
      message: `Xoá "${flow.name}"? Dữ liệu đã lưu trong bảng vẫn được giữ.`,
      confirmLabel: 'Xoá',
      danger: true,
    })
    if (!ok) return
    const res = await attempt(api.deleteFlow(flow.id))
    if (res.ok) {
      toast.success('Đã xoá')
      void reload()
    } else toast.error(res.error)
  }

  const importFile = async (file: File) => {
    try {
      const parsed = JSON.parse(await file.text()) as object
      if (!isFlowUpsert(parsed)) throw new Error('File không đúng định dạng flow (cần name + definition.nodes)')
      await createFrom({ ...parsed, name: `${parsed.name}`, schedule_enabled: false, schedule: parsed.schedule ?? null, description: parsed.description ?? null })
    } catch (e) {
      toast.error(e instanceof Error ? e.message : 'Không đọc được file')
    }
  }

  const visible = (flows ?? []).filter(
    (f) => !q.trim() || `${f.name} ${f.description ?? ''}`.toLowerCase().includes(q.trim().toLowerCase()),
  )

  return (
    <div className="page">
      <div className="page-head">
        <div>
          <h1>Flows</h1>
          <p className="muted">Các crawler bạn đã cấu hình</p>
        </div>
        <div className="grow" />
        <div className="search-box">
          <Search size={14} />
          <input placeholder="Tìm flow…" value={q} onChange={(e) => setQ(e.target.value)} />
        </div>
        <input
          ref={fileInput}
          type="file"
          accept="application/json,.json"
          hidden
          onChange={(e) => {
            const file = e.target.files?.[0]
            if (file) void importFile(file)
            e.target.value = ''
          }}
        />
        <Button icon={Upload} onClick={() => fileInput.current?.click()}>
          Nhập JSON
        </Button>
        <Button variant="primary" icon={Plus} onClick={() => setCreating(true)}>
          Tạo flow
        </Button>
      </div>

      {flows === null ? (
        <SkeletonRows rows={5} />
      ) : flows.length === 0 ? (
        <EmptyState
          icon={Workflow}
          title="Chưa có flow nào"
          action={
            <Button variant="primary" icon={Plus} onClick={() => setCreating(true)}>
              Tạo flow đầu tiên
            </Button>
          }
        >
          Bắt đầu từ mẫu có sẵn hoặc một flow trống.
        </EmptyState>
      ) : (
        <div className="card-list">
          {visible.map((f) => (
            <div className="flow-card" key={f.id}>
              <Link to={`/flows/${f.id}`} className="flow-card-main">
                <div className="flow-card-title">
                  {f.name}
                  {f.schedule_enabled && f.schedule && (
                    <Badge tone="accent" title="Chạy theo lịch">
                      <Clock size={11} /> {f.schedule}
                    </Badge>
                  )}
                </div>
                {f.description && <div className="flow-card-desc">{f.description}</div>}
                <div className="flow-card-meta">
                  <LastRun flowId={f.id} />
                  <span className="muted small">Cập nhật {new Date(f.updated_at).toLocaleString()}</span>
                </div>
              </Link>
              <div className="flow-card-actions">
                <Button size="sm" variant="ghost" icon={FolderOpen} title="Mở" onClick={() => navigate(`/flows/${f.id}`)} />
                <Button size="sm" variant="ghost" icon={Copy} title="Nhân bản" onClick={() => void duplicate(f)} />
                <Button size="sm" variant="ghost" icon={FileJson} title="Xuất JSON" onClick={() => void exportJson(f)} />
                <Button size="sm" variant="ghost" icon={Trash2} title="Xoá" onClick={() => void remove(f)} />
              </div>
            </div>
          ))}
          {visible.length === 0 && <div className="table-empty">Không có flow khớp “{q}”.</div>}
        </div>
      )}

      {creating && <CreateFlowDialog onClose={() => setCreating(false)} onCreate={createFrom} />}
    </div>
  )
}
