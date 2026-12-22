import { useCallback, useEffect, useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { ChevronLeft, ChevronRight, Database, Download, FileSpreadsheet, RefreshCw, Search, Table2, X } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { ColumnToggle, DataTable } from '../../components/DataTable'
import { Button } from '../../components/ui/Button'
import { EmptyState, SkeletonRows } from '../../components/ui/Feedback'
import { Select } from '../../components/ui/form'
import { useToast } from '../../components/ui/feedback-context'
import type { ExportFormat, TableRows } from '../../types/flow'

const PAGE_SIZES = ['25', '50', '100', '200'] as const
// Internal tables of the app, hidden by default in the table list
const SYSTEM_TABLES = new Set(['executions', 'crawl_queue', 'batch_progress', 'raw_pages', 'crawler_flows', 'alembic_version'])

export function DataPage() {
  const toast = useToast()
  const [params, setParams] = useSearchParams()
  const table = params.get('table')
  const executionId = params.get('execution_id')
  const [tables, setTables] = useState<string[] | null>(null)
  const [showSystem, setShowSystem] = useState(false)
  const [filter, setFilter] = useState('')

  useEffect(() => {
    void attempt(api.listTables()).then((res) => {
      if (res.ok) setTables(res.value)
      else {
        setTables([])
        toast.error(res.error)
      }
    })
  }, [toast])

  const listed = (tables ?? [])
    .filter((t) => showSystem || !SYSTEM_TABLES.has(t))
    .filter((t) => !filter || t.toLowerCase().includes(filter.toLowerCase()))

  const select = (t: string) => setParams({ table: t })

  return (
    <div className="data-page">
      <aside className="data-sidebar">
        <div className="palette-search">
          <Search size={14} />
          <input placeholder="Tìm bảng…" value={filter} onChange={(e) => setFilter(e.target.value)} />
        </div>
        <div className="data-tables">
          {tables === null && <SkeletonRows rows={6} />}
          {listed.map((t) => (
            <button type="button" key={t} className={`data-table-item ${t === table ? 'active' : ''}`} onClick={() => select(t)}>
              <Table2 size={14} />
              <span className="mono">{t}</span>
            </button>
          ))}
          {tables !== null && listed.length === 0 && <div className="palette-empty">Không có bảng.</div>}
        </div>
        <label className="check small">
          <input type="checkbox" checked={showSystem} onChange={(e) => setShowSystem(e.target.checked)} />
          Hiện bảng hệ thống
        </label>
      </aside>
      <section className="data-main">
        {table ? (
          <TableView
            key={`${table}:${executionId ?? ''}`}
            table={table}
            executionId={executionId}
            onClearExecution={() => setParams({ table })}
            onExecutionChange={(id) => setParams(id ? { table, execution_id: id } : { table })}
          />
        ) : (
          <EmptyState icon={Database} title="Chọn một bảng">
            Dữ liệu do node Save ghi vào sẽ xuất hiện ở đây. Có thể lọc theo lần chạy và xuất CSV/XLSX.
          </EmptyState>
        )}
      </section>
    </div>
  )
}

function TableView({
  table,
  executionId,
  onClearExecution,
  onExecutionChange,
}: {
  table: string
  executionId: string | null
  onClearExecution: () => void
  onExecutionChange: (id: string | null) => void
}) {
  const toast = useToast()
  const [pageSize, setPageSize] = useState<(typeof PAGE_SIZES)[number]>('50')
  const [offset, setOffset] = useState(0)
  const [q, setQ] = useState('')
  const [query, setQuery] = useState('')
  const [data, setData] = useState<TableRows | null>(null)
  const [loading, setLoading] = useState(true)
  const [hidden, setHidden] = useState<Set<string>>(new Set())
  const [execInput, setExecInput] = useState(executionId ?? '')
  const [exporting, setExporting] = useState<ExportFormat | null>(null)
  const limit = Number(pageSize)

  const load = useCallback(async () => {
    setLoading(true)
    const res = await attempt(api.tableRows(table, { limit, offset, executionId, q: query || null }))
    setLoading(false)
    if (res.ok) setData(res.value)
    else toast.error(res.error)
  }, [table, limit, offset, executionId, query, toast])

  useEffect(() => {
    void load()
  }, [load])

  // Debounce search typing
  useEffect(() => {
    const t = window.setTimeout(() => {
      setOffset(0)
      setQuery(q.trim())
    }, 350)
    return () => window.clearTimeout(t)
  }, [q])

  const columns = useMemo(() => data?.columns ?? [], [data])

  const doExport = async (format: ExportFormat) => {
    setExporting(format)
    const res = await attempt(api.exportTable(table, format, executionId))
    setExporting(null)
    if (res.ok) toast.success(`Đã tải ${res.value}`)
    else toast.error(res.error)
  }

  const total = data?.total ?? 0
  const end = Math.min(offset + limit, total)

  return (
    <div className="table-view">
      <div className="page-head compact">
        <div>
          <h2 className="mono">{table}</h2>
          <p className="muted">{loading && !data ? 'Đang tải…' : `${total.toLocaleString()} bản ghi${executionId ? ' trong lần chạy này' : ''}`}</p>
        </div>
        <div className="grow" />
        <Button icon={Download} loading={exporting === 'csv'} onClick={() => void doExport('csv')}>
          CSV
        </Button>
        <Button icon={FileSpreadsheet} loading={exporting === 'xlsx'} onClick={() => void doExport('xlsx')}>
          Excel
        </Button>
      </div>
      <div className="toolbar-row">
        <div className="search-box">
          <Search size={14} />
          <input placeholder="Tìm trong dữ liệu…" value={q} onChange={(e) => setQ(e.target.value)} />
        </div>
        <div className="search-box">
          <input
            className="mono"
            placeholder="Lọc theo execution id"
            value={execInput}
            onChange={(e) => setExecInput(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && onExecutionChange(execInput.trim() || null)}
          />
          {executionId && (
            <button type="button" className="icon-btn" onClick={onClearExecution} aria-label="Bỏ lọc">
              <X size={14} />
            </button>
          )}
        </div>
        <div className="grow" />
        <ColumnToggle columns={columns} hidden={hidden} onChange={setHidden} />
        <Button size="sm" variant="ghost" icon={RefreshCw} onClick={() => void load()} title="Tải lại" />
      </div>
      <div className="table-area">
        {loading && !data ? <SkeletonRows rows={8} /> : <DataTable rows={data?.rows ?? []} columns={columns} hidden={hidden} offset={offset} />}
      </div>
      <div className="pager">
        <span className="muted">
          {total === 0 ? '0' : `${offset + 1}–${end}`} / {total.toLocaleString()}
        </span>
        <div className="grow" />
        <span className="muted small">Mỗi trang</span>
        <Select
          value={pageSize}
          options={PAGE_SIZES}
          onChange={(v) => {
            setPageSize(v)
            setOffset(0)
          }}
        />
        <Button size="sm" icon={ChevronLeft} disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - limit))} aria-label="Trang trước" />
        <Button size="sm" icon={ChevronRight} disabled={end >= total} onClick={() => setOffset(offset + limit)} aria-label="Trang sau" />
      </div>
    </div>
  )
}
