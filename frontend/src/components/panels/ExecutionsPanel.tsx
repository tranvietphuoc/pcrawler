import { useCallback, useEffect, useState } from 'react'
import { api, attempt } from '../../api/client'
import type { DataRow, ExecutionLog, ExecutionStatus, ExecutionSummary } from '../../types/flow'
import { DataTable } from './PreviewDrawer'

const POLL_MS = 3000
const PAGE_SIZE = 50
const ACTIVE = new Set(['queued', 'pending', 'running'])

function logText(log: ExecutionLog): string {
  return typeof log === 'string' ? log : (log.message ?? JSON.stringify(log))
}

interface ExecutionsPanelProps {
  flowId: number
  tables: string[]
  refreshKey: number
}

function TableViewer({ table }: { table: string }) {
  const [offset, setOffset] = useState(0)
  const [rows, setRows] = useState<DataRow[]>([])
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    void attempt(api.tableData(table, PAGE_SIZE, offset)).then((res) => {
      if (cancelled) return
      if (res.ok) {
        setRows(res.value)
        setError(null)
      } else {
        setError(res.error)
      }
    })
    return () => {
      cancelled = true
    }
  }, [table, offset])

  return (
    <div>
      <div className="row">
        <strong>Bảng {table}</strong>
        <button disabled={offset === 0} onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))}>
          ← Trước
        </button>
        <span className="muted">
          {offset + 1}–{offset + rows.length}
        </span>
        <button disabled={rows.length < PAGE_SIZE} onClick={() => setOffset(offset + PAGE_SIZE)}>
          Sau →
        </button>
      </div>
      {error ? <pre className="error">{error}</pre> : <DataTable rows={rows} />}
    </div>
  )
}

export function ExecutionsPanel({ flowId, tables, refreshKey }: ExecutionsPanelProps) {
  const [executions, setExecutions] = useState<ExecutionSummary[]>([])
  const [error, setError] = useState<string | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const [detail, setDetail] = useState<ExecutionStatus | null>(null)
  const [table, setTable] = useState<string | null>(null)

  const reload = useCallback(async () => {
    const res = await attempt(api.listExecutions(flowId))
    if (res.ok) {
      setExecutions(res.value)
      setError(null)
    } else {
      setError(res.error)
    }
  }, [flowId])

  const hasActive = executions.some((e) => ACTIVE.has(e.status))

  useEffect(() => {
    void reload()
  }, [reload, refreshKey])

  useEffect(() => {
    if (!hasActive && !(detail && ACTIVE.has(detail.status))) return
    const timer = window.setInterval(() => {
      void reload()
      if (selected) {
        void attempt(api.executionStatus(selected)).then((res) => res.ok && setDetail(res.value))
      }
    }, POLL_MS)
    return () => window.clearInterval(timer)
  }, [hasActive, reload, selected, detail])

  const open = async (id: string) => {
    setSelected(id)
    const res = await attempt(api.executionStatus(id))
    if (res.ok) setDetail(res.value)
    else setError(res.error)
  }

  return (
    <div className="page executions">
      <div className="row">
        <h3>Lịch sử chạy</h3>
        <button onClick={() => void reload()}>Làm mới</button>
        {tables.map((t) => (
          <button key={t} onClick={() => setTable(t)}>
            Xem dữ liệu: {t}
          </button>
        ))}
      </div>
      {error && <pre className="error">{error}</pre>}
      <table className="list-table">
        <thead>
          <tr>
            <th>Execution</th>
            <th>Trạng thái</th>
            <th>Bắt đầu</th>
            <th>Kết thúc</th>
            <th>Lỗi</th>
          </tr>
        </thead>
        <tbody>
          {executions.map((e) => (
            <tr key={e.id} className={selected === e.id ? 'selected' : ''} onClick={() => void open(e.id)}>
              <td className="mono">{e.id.slice(0, 8)}</td>
              <td>
                <span className={`status status-${e.status}`}>{e.status}</span>
              </td>
              <td>{e.started_at ? new Date(e.started_at).toLocaleString() : ''}</td>
              <td>{e.completed_at ? new Date(e.completed_at).toLocaleString() : ''}</td>
              <td className="error-text">{e.error?.split('\n')[0] ?? ''}</td>
            </tr>
          ))}
          {executions.length === 0 && (
            <tr>
              <td colSpan={5} className="muted">
                Chưa có lần chạy nào.
              </td>
            </tr>
          )}
        </tbody>
      </table>
      {selected && detail && (
        <div className="card">
          <strong>{selected}</strong> — <span className={`status status-${detail.status}`}>{detail.status}</span>
          <pre className="logs">{(detail.logs ?? []).slice(-50).map(logText).join('\n')}</pre>
        </div>
      )}
      {table && <TableViewer key={table} table={table} />}
    </div>
  )
}
