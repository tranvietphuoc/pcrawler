import { useState } from 'react'
import { Columns3 } from 'lucide-react'
import type { CellValue, DataRow } from '../types/flow'
import { Button } from './ui/Button'

export function formatCell(value: CellValue | undefined): string {
  if (value === null || value === undefined) return ''
  if (Array.isArray(value) && value.every((v) => typeof v === 'string')) return value.join(', ')
  if (typeof value === 'object') return JSON.stringify(value)
  return String(value)
}

export function columnsOf(rows: DataRow[]): string[] {
  return Array.from(new Set(rows.flatMap((r) => Object.keys(r))))
}

export function toCsv(rows: DataRow[], columns: string[]): string {
  const esc = (s: string) => (/[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s)
  return [columns.map(esc).join(','), ...rows.map((r) => columns.map((c) => esc(formatCell(r[c]))).join(','))].join('\n')
}

interface DataTableProps {
  rows: DataRow[]
  columns?: string[]
  hidden?: Set<string>
  compact?: boolean
  offset?: number
}

export function DataTable({ rows, columns, hidden, compact, offset = 0 }: DataTableProps) {
  const cols = (columns ?? columnsOf(rows)).filter((c) => !hidden?.has(c))
  if (rows.length === 0) return <div className="table-empty">Không có bản ghi.</div>
  return (
    <div className={`data-table-wrap ${compact ? 'compact' : ''}`}>
      <table className="data-table">
        <thead>
          <tr>
            <th className="rownum">#</th>
            {cols.map((c) => (
              <th key={c}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row, i) => (
            <tr key={i}>
              <td className="rownum">{offset + i + 1}</td>
              {cols.map((c) => {
                const text = formatCell(row[c])
                return (
                  <td key={c} title={text}>
                    {text}
                  </td>
                )
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

/** Dropdown with a checkbox per column. */
export function ColumnToggle({ columns, hidden, onChange }: { columns: string[]; hidden: Set<string>; onChange: (h: Set<string>) => void }) {
  const [open, setOpen] = useState(false)
  return (
    <div className="popover-anchor">
      <Button size="sm" icon={Columns3} onClick={() => setOpen(!open)}>
        Cột ({columns.length - hidden.size}/{columns.length})
      </Button>
      {open && (
        <>
          <div className="popover-backdrop" onClick={() => setOpen(false)} />
          <div className="popover">
            <div className="popover-actions">
              <button type="button" className="link" onClick={() => onChange(new Set())}>
                Hiện tất cả
              </button>
              <button type="button" className="link" onClick={() => onChange(new Set(columns))}>
                Ẩn tất cả
              </button>
            </div>
            {columns.map((c) => (
              <label key={c} className="check">
                <input
                  type="checkbox"
                  checked={!hidden.has(c)}
                  onChange={(e) => {
                    const next = new Set(hidden)
                    if (e.target.checked) next.delete(c)
                    else next.add(c)
                    onChange(next)
                  }}
                />
                <span className="mono">{c}</span>
              </label>
            ))}
          </div>
        </>
      )}
    </div>
  )
}
