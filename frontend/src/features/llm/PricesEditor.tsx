import { Plus, Trash2 } from 'lucide-react'
import { useState } from 'react'
import { Button } from '../../components/ui/Button'
import type { ModelPrice } from '../../types/flow'

interface PriceRow {
  model: string
  input: string
  output: string
  cacheRead: string
  cacheWrite: string
}

function toRows(prices: Record<string, ModelPrice>): PriceRow[] {
  return Object.entries(prices).map(([model, p]) => ({
    model,
    input: String(p.input_per_mtok ?? ''),
    output: String(p.output_per_mtok ?? ''),
    cacheRead: p.cache_read_per_mtok === null || p.cache_read_per_mtok === undefined ? '' : String(p.cache_read_per_mtok),
    cacheWrite: p.cache_write_per_mtok === null || p.cache_write_per_mtok === undefined ? '' : String(p.cache_write_per_mtok),
  }))
}

function num(text: string): number | null {
  if (text.trim() === '') return null
  const n = Number(text)
  return Number.isFinite(n) && n >= 0 ? n : null
}

function toPrices(rows: PriceRow[]): Record<string, ModelPrice> {
  const out: Record<string, ModelPrice> = {}
  for (const r of rows) {
    const model = r.model.trim()
    if (!model) continue
    const price: ModelPrice = { input_per_mtok: num(r.input) ?? 0, output_per_mtok: num(r.output) ?? 0 }
    const read = num(r.cacheRead)
    const write = num(r.cacheWrite)
    if (read !== null) price.cache_read_per_mtok = read
    if (write !== null) price.cache_write_per_mtok = write
    out[model] = price
  }
  return out
}

interface PricesEditorProps {
  value: Record<string, ModelPrice>
  onChange: (value: Record<string, ModelPrice>) => void
  suggestedModel: string | null
}

/** Rows kept locally so typing a model name doesn't reorder/merge entries. */
export function PricesEditor({ value, onChange, suggestedModel }: PricesEditorProps) {
  const [rows, setRows] = useState<PriceRow[]>(() => toRows(value))
  const commit = (next: PriceRow[]) => {
    setRows(next)
    onChange(toPrices(next))
  }
  const update = (i: number, patch: Partial<PriceRow>) => commit(rows.map((r, j) => (j === i ? { ...r, ...patch } : r)))

  return (
    <div className="prices">
      {rows.length > 0 && (
        <table className="list-table compact">
          <thead>
            <tr>
              <th>Model</th>
              <th>Input $/1M</th>
              <th>Output $/1M</th>
              <th>Cache đọc $/1M</th>
              <th>Cache ghi $/1M</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {rows.map((r, i) => (
              <tr key={i}>
                <td>
                  <input className="input mono" value={r.model} placeholder="model-id" onChange={(e) => update(i, { model: e.target.value })} />
                </td>
                <td>
                  <input className="input" inputMode="decimal" value={r.input} placeholder="0" onChange={(e) => update(i, { input: e.target.value })} />
                </td>
                <td>
                  <input className="input" inputMode="decimal" value={r.output} placeholder="0" onChange={(e) => update(i, { output: e.target.value })} />
                </td>
                <td>
                  <input className="input" inputMode="decimal" value={r.cacheRead} placeholder="= input" onChange={(e) => update(i, { cacheRead: e.target.value })} />
                </td>
                <td>
                  <input className="input" inputMode="decimal" value={r.cacheWrite} placeholder="= input" onChange={(e) => update(i, { cacheWrite: e.target.value })} />
                </td>
                <td>
                  <Button variant="ghost" size="sm" icon={Trash2} aria-label="Xoá" onClick={() => commit(rows.filter((_, j) => j !== i))} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      <Button
        size="sm"
        variant="ghost"
        icon={Plus}
        onClick={() => setRows([...rows, { model: rows.length === 0 && suggestedModel ? suggestedModel : '', input: '', output: '', cacheRead: '', cacheWrite: '' }])}
      >
        Thêm giá model
      </Button>
    </div>
  )
}
