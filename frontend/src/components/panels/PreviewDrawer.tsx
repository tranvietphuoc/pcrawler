import { useState } from 'react'
import type { CellValue, DataRow, PreviewResult } from '../../types/flow'

export function formatCell(value: CellValue | undefined): string {
  if (value === null || value === undefined) return ''
  if (Array.isArray(value) && value.every((v) => typeof v === 'string')) return value.join(', ')
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}

export function DataTable({ rows }: { rows: DataRow[] }) {
  if (rows.length === 0) return <div className="muted">Không có bản ghi.</div>
  const columns = Array.from(new Set(rows.flatMap((r) => Object.keys(r))))
  return (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            <th>#</th>
            {columns.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i}>
              <td className="muted">{i + 1}</td>
              {columns.map((c) => (
                <td key={c} title={formatCell(row[c])}>
                  {formatCell(row[c])}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

type Tab = 'records' | 'errors' | 'logs'

interface PreviewDrawerProps {
  result: PreviewResult | null
  loading: boolean
  error: string | null
  onClose: () => void
}

export function PreviewDrawer({ result, loading, error, onClose }: PreviewDrawerProps) {
  const [tab, setTab] = useState<Tab>('records')
  return (
    <div className="drawer">
      <div className="drawer-header">
        <strong>Preview</strong>
        {result && (
          <div className="tabs">
            <button className={tab === 'records' ? 'active' : ''} onClick={() => setTab('records')}>
              Bản ghi ({result.records.length})
            </button>
            <button className={tab === 'errors' ? 'active' : ''} onClick={() => setTab('errors')}>
              Lỗi ({result.errors.length})
            </button>
            <button className={tab === 'logs' ? 'active' : ''} onClick={() => setTab('logs')}>
              Log ({result.logs.length})
            </button>
          </div>
        )}
        <button className="ghost right" onClick={onClose}>
          ✕
        </button>
      </div>
      <div className="drawer-body">
        {loading && <div className="muted">Đang chạy preview…</div>}
        {error && <pre className="error">{error}</pre>}
        {result && !loading && tab === 'records' && <DataTable rows={result.records} />}
        {result && !loading && tab === 'errors' && (
          <ul className="list">
            {result.errors.map((e, i) => (
              <li key={i}>
                <span className="badge danger">{e.node_id}</span> {e.url && <span className="mono">{e.url}</span>}
                <div className="error-text">{e.error}</div>
              </li>
            ))}
            {result.errors.length === 0 && <li className="muted">Không có lỗi.</li>}
          </ul>
        )}
        {result && !loading && tab === 'logs' && <pre className="logs">{result.logs.join('\n')}</pre>}
      </div>
    </div>
  )
}
