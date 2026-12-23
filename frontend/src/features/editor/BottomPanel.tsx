import { useCallback, useEffect, useMemo, useRef, useState, type PointerEvent } from 'react'
import { Braces, ChevronDown, ChevronUp, ClipboardCopy, Download, FileSpreadsheet, RefreshCw, Table2 } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { ColumnToggle, DataTable, columnsOf, toCsv } from '../../components/DataTable'
import { Badge, StatusBadge } from '../../components/ui/Badge'
import { Button } from '../../components/ui/Button'
import { EmptyState, SkeletonRows } from '../../components/ui/Feedback'
import { Tabs } from '../../components/ui/Tabs'
import { useToast } from '../../components/ui/feedback-context'
import type { ExecutionLog, ExecutionStatus, ExecutionSummary, ExportFormat, LlmUsageEntry, PreviewResult, UsageTotals } from '../../types/flow'
import { fmtTokens, fmtUsd } from '../llm/format'
import { useNavigate } from 'react-router-dom'

export type BottomTab = 'preview' | 'logs' | 'errors' | 'runs'

interface BottomPanelProps {
  tab: BottomTab
  onTabChange: (tab: BottomTab) => void
  open: boolean
  onToggle: (open: boolean) => void
  preview: PreviewResult | null
  previewLoading: boolean
  flowId: number
  tables: string[]
  runsKey: number
  onSelectNode: (id: string) => void
}

const MIN_H = 160
const POLL_MS = 3000
const ACTIVE = new Set(['queued', 'pending', 'running'])

export function BottomPanel(props: BottomPanelProps) {
  const [height, setHeight] = useState(300)
  const drag = useRef<{ y: number; h: number } | null>(null)

  const onPointerDown = (e: PointerEvent<HTMLDivElement>) => {
    drag.current = { y: e.clientY, h: height }
    e.currentTarget.setPointerCapture(e.pointerId)
  }
  const onPointerMove = (e: PointerEvent<HTMLDivElement>) => {
    if (!drag.current) return
    const max = window.innerHeight * 0.75
    setHeight(Math.min(max, Math.max(MIN_H, drag.current.h + drag.current.y - e.clientY)))
  }

  const p = props.preview
  return (
    <div className={`bottom-panel ${props.open ? '' : 'collapsed'}`} style={props.open ? { height } : undefined}>
      {props.open && (
        <div className="resize-handle" onPointerDown={onPointerDown} onPointerMove={onPointerMove} onPointerUp={() => (drag.current = null)} />
      )}
      <div className="bottom-head">
        <Tabs<BottomTab>
          size="sm"
          value={props.tab}
          onChange={(t) => {
            props.onTabChange(t)
            props.onToggle(true)
          }}
          items={[
            { key: 'preview', label: <>Preview {p && <Badge tone="info">{p.records.length}</Badge>}</> },
            { key: 'logs', label: <>Log {p && <Badge>{p.logs.length}</Badge>}</> },
            { key: 'errors', label: <>Lỗi {p && p.errors.length > 0 && <Badge tone="danger">{p.errors.length}</Badge>}</> },
            { key: 'runs', label: 'Lịch sử chạy' },
          ]}
        />
        <div className="grow" />
        <Button variant="ghost" size="sm" icon={props.open ? ChevronDown : ChevronUp} onClick={() => props.onToggle(!props.open)} aria-label="Thu gọn" />
      </div>
      {props.open && (
        <div className="bottom-body">
          {props.tab === 'preview' && <PreviewTab preview={p} loading={props.previewLoading} />}
          {props.tab === 'logs' &&
            (p ? <pre className="logs">{p.logs.join('\n') || '(trống)'}</pre> : <EmptyHint />)}
          {props.tab === 'errors' && (p ? <ErrorsTab preview={p} onSelectNode={props.onSelectNode} /> : <EmptyHint />)}
          {props.tab === 'runs' && <RunsTab flowId={props.flowId} tables={props.tables} refreshKey={props.runsKey} />}
        </div>
      )}
    </div>
  )
}

function EmptyHint() {
  return (
    <EmptyState icon={Table2} title="Chưa chạy Preview">
      Bấm <strong>Preview</strong> (Ctrl+Enter) để chạy thử flow với giới hạn nhỏ, không ghi vào DB.
    </EmptyState>
  )
}

function PreviewTab({ preview, loading }: { preview: PreviewResult | null; loading: boolean }) {
  const toast = useToast()
  const [json, setJson] = useState(false)
  const [hidden, setHidden] = useState<Set<string>>(new Set())
  const columns = useMemo(() => (preview ? columnsOf(preview.records) : []), [preview])

  if (loading) return <SkeletonRows rows={5} />
  if (!preview) return <EmptyHint />

  const visible = columns.filter((c) => !hidden.has(c))
  const copy = (text: string, what: string) =>
    void navigator.clipboard?.writeText(text).then(() => toast.success(`Đã copy ${what}`))

  return (
    <div className="stack-sm fill">
      <div className="toolbar-row">
        <span className="muted">{preview.records.length} bản ghi</span>
        {preview.llm_usage && preview.llm_usage.length > 0 && <LlmUsageChip usage={preview.llm_usage} />}
        <div className="grow" />
        <ColumnToggle columns={columns} hidden={hidden} onChange={setHidden} />
        <Button size="sm" icon={Braces} variant={json ? 'primary' : 'secondary'} onClick={() => setJson(!json)}>
          JSON
        </Button>
        <Button
          size="sm"
          icon={ClipboardCopy}
          onClick={() => copy(JSON.stringify(preview.records.map((r) => Object.fromEntries(visible.map((c) => [c, r[c] ?? null]))), null, 2), 'JSON')}
        >
          Copy JSON
        </Button>
        <Button size="sm" icon={ClipboardCopy} onClick={() => copy(toCsv(preview.records, visible), 'CSV')}>
          Copy CSV
        </Button>
      </div>
      {json ? (
        <pre className="logs fill">{JSON.stringify(preview.records, null, 2)}</pre>
      ) : (
        <DataTable rows={preview.records} columns={columns} hidden={hidden} />
      )}
    </div>
  )
}

function LlmUsageChip({ usage }: { usage: LlmUsageEntry[] }) {
  const tokens = usage.reduce((sum, u) => sum + u.input_tokens + u.output_tokens, 0)
  const calls = usage.reduce((sum, u) => sum + u.calls, 0)
  // Cost only when every entry carries a provider-reported cost
  const reported = usage.every((u) => u.cost_usd !== null)
  const cost = usage.reduce((sum, u) => sum + (u.cost_usd ?? 0), 0)
  const detail = usage
    .map(
      (u) =>
        `${u.model}: ${u.calls} lượt, ${fmtTokens(u.input_tokens)} vào / ${fmtTokens(u.output_tokens)} ra` +
        (u.cost_usd !== null ? `, ${fmtUsd(u.cost_usd)}` : ''),
    )
    .join('\n')
  return (
    <Badge tone="accent" title={detail}>
      LLM: {calls} lượt · {fmtTokens(tokens)} token{reported ? ` · ${fmtUsd(cost)}` : ''}
    </Badge>
  )
}

function ErrorsTab({ preview, onSelectNode }: { preview: PreviewResult; onSelectNode: (id: string) => void }) {
  if (preview.errors.length === 0) return <div className="table-empty">Không có lỗi.</div>
  return (
    <ul className="error-list">
      {preview.errors.map((e, i) => (
        <li key={i}>
          <button type="button" className="link mono" onClick={() => onSelectNode(e.node_id)}>
            {e.node_id}
          </button>
          {e.url && <span className="mono muted small"> {e.url}</span>}
          <div className="text-danger">{e.error}</div>
        </li>
      ))}
    </ul>
  )
}

function logText(log: ExecutionLog): string {
  return typeof log === 'string' ? log : (log.message ?? JSON.stringify(log))
}

function duration(e: ExecutionSummary): string {
  if (!e.started_at) return ''
  const end = e.completed_at ? new Date(e.completed_at).getTime() : Date.now()
  const s = Math.max(0, Math.round((end - new Date(e.started_at).getTime()) / 1000))
  return s < 60 ? `${s}s` : `${Math.floor(s / 60)}m ${s % 60}s`
}

function RunsTab({ flowId, tables, refreshKey }: { flowId: number; tables: string[]; refreshKey: number }) {
  const toast = useToast()
  const navigate = useNavigate()
  const [runs, setRuns] = useState<ExecutionSummary[] | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const [detail, setDetail] = useState<ExecutionStatus | null>(null)

  const reload = useCallback(async () => {
    const res = await attempt(api.listExecutions(flowId))
    if (res.ok) setRuns(res.value)
    else toast.error(res.error)
  }, [flowId, toast])

  useEffect(() => {
    void reload()
  }, [reload, refreshKey])

  const active = (runs ?? []).some((r) => ACTIVE.has(r.status))
  useEffect(() => {
    if (!active) return
    const timer = window.setInterval(() => {
      void reload()
      if (selected) void attempt(api.executionStatus(selected)).then((r) => r.ok && setDetail(r.value))
    }, POLL_MS)
    return () => window.clearInterval(timer)
  }, [active, reload, selected])

  const open = async (id: string) => {
    setSelected(id)
    const res = await attempt(api.executionStatus(id))
    if (res.ok) setDetail(res.value)
  }

  const exportRun = async (table: string, format: ExportFormat, executionId: string) => {
    const res = await attempt(api.exportTable(table, format, executionId))
    if (res.ok) toast.success(`Đã tải ${res.value}`)
    else toast.error(res.error)
  }

  if (runs === null) return <SkeletonRows rows={3} />
  const costHeader = <FlowCostSummary flowId={flowId} refreshKey={refreshKey} />
  if (runs.length === 0)
    return (
      <EmptyState icon={RefreshCw} title="Chưa có lần chạy">
        Bấm <strong>Chạy</strong> để đưa flow vào hàng đợi.
      </EmptyState>
    )

  return (
    <div className="runs">
      <div className="runs-list">
        {costHeader}
        <table className="list-table">
          <thead>
            <tr>
              <th>Lần chạy</th>
              <th>Trạng thái</th>
              <th>Bắt đầu</th>
              <th>Thời gian</th>
              <th className="num">LLM token</th>
              <th className="num">Chi phí</th>
              <th>Xuất dữ liệu</th>
            </tr>
          </thead>
          <tbody>
            {runs.map((r) => (
              <tr key={r.id} className={selected === r.id ? 'selected' : ''} onClick={() => void open(r.id)}>
                <td className="mono">{r.id.slice(0, 8)}</td>
                <td>
                  <StatusBadge status={r.status} />
                </td>
                <td>{r.started_at ? new Date(r.started_at).toLocaleString() : ''}</td>
                <td>{duration(r)}</td>
                <td className="num">{r.llm_tokens ? fmtTokens(r.llm_tokens) : '—'}</td>
                <td className="num">{r.llm_cost_usd !== null && r.llm_cost_usd !== undefined ? fmtUsd(r.llm_cost_usd) : '—'}</td>
                <td onClick={(e) => e.stopPropagation()}>
                  {tables.map((t) => (
                    <span key={t} className="run-actions">
                      <Button size="sm" variant="ghost" icon={Table2} title={`Xem ${t}`} onClick={() => navigate(`/data?table=${encodeURIComponent(t)}&execution_id=${r.id}`)} />
                      <Button size="sm" variant="ghost" icon={Download} title={`CSV ${t}`} onClick={() => void exportRun(t, 'csv', r.id)} />
                      <Button size="sm" variant="ghost" icon={FileSpreadsheet} title={`XLSX ${t}`} onClick={() => void exportRun(t, 'xlsx', r.id)} />
                    </span>
                  ))}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      {selected && detail && (
        <div className="runs-detail">
          <div className="toolbar-row">
            <span className="mono">{selected.slice(0, 8)}</span>
            <StatusBadge status={detail.status} />
          </div>
          {detail.error && <pre className="logs text-danger">{detail.error.split('\n')[0]}</pre>}
          <pre className="logs fill">{(detail.logs ?? []).slice(-200).map(logText).join('\n')}</pre>
        </div>
      )}
    </div>
  )
}

function FlowCostSummary({ flowId, refreshKey }: { flowId: number; refreshKey: number }) {
  const [totals, setTotals] = useState<UsageTotals | null>(null)
  useEffect(() => {
    let alive = true
    void attempt(api.llmUsage({ days: 30, flowId })).then((res) => alive && res.ok && setTotals(res.value.totals))
    return () => {
      alive = false
    }
  }, [flowId, refreshKey])
  if (!totals || totals.calls === 0) return null
  return (
    <div className="toolbar-row runs-cost">
      <span className="muted">LLM 30 ngày:</span>
      <strong>{fmtTokens(totals.input_tokens + totals.output_tokens)} token</strong>
      <span className="muted">· {totals.calls} lượt</span>
      {totals.cost_usd > 0 && <span className="muted">· {fmtUsd(totals.cost_usd)} (provider báo)</span>}
    </div>
  )
}
