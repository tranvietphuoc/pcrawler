import { useEffect, useState } from 'react'
import { BarChart3 } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { EmptyState, SkeletonRows } from '../../components/ui/Feedback'
import { Segmented } from '../../components/ui/form'
import type { UsageByDay, UsageReport } from '../../types/flow'
import { fmtTokens, fmtUsd } from './format'

const PERIODS = ['7', '30', '90'] as const
type Period = (typeof PERIODS)[number]

function DayBars({ days }: { days: UsageByDay[] }) {
  // Tokens by default; cost only when every day's calls all reported a cost
  const byCost = days.length > 0 && days.every((d) => d.rows_without_cost === 0 && d.cost_usd > 0)
  const valueOf = (d: UsageByDay) => (byCost ? d.cost_usd : d.input_tokens + d.output_tokens)
  const max = Math.max(...days.map(valueOf), 0)
  const labelEvery = Math.max(1, Math.ceil(days.length / 15))
  return (
    <div className="usage-chart">
      <div className="usage-chart-label muted">{byCost ? 'Chi phí theo ngày' : 'Token theo ngày'}</div>
      <div className="usage-bars">
        {days.map((d, i) => {
          const v = valueOf(d)
          const label = `${d.day}: ${byCost ? fmtUsd(v) : `${fmtTokens(v)} token`} · ${d.calls} lượt gọi`
          return (
            <div key={d.day} className="usage-bar" title={label}>
              <div className="usage-bar-fill" style={{ height: `${max ? Math.max(2, (v / max) * 100) : 0}%` }} />
              <span className="usage-bar-day">{i % labelEvery === 0 ? d.day.slice(5) : ' '}</span>
            </div>
          )
        })}
      </div>
    </div>
  )
}

export function UsageView() {
  const [period, setPeriod] = useState<Period>('30')
  const [report, setReport] = useState<UsageReport | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let alive = true
    void attempt(api.llmUsage({ days: Number(period) })).then((res) => {
      if (!alive) return
      if (res.ok) {
        setReport(res.value)
        setError(null)
      } else setError(res.error)
    })
    return () => {
      alive = false
    }
  }, [period])

  const t = report?.totals
  // Show cost only when some provider actually reported one
  const hasCost = Boolean(t && t.cost_usd > 0)
  return (
    <div className="stack">
      <div className="toolbar-row">
        <Segmented<Period> value={period} options={PERIODS} format={(p) => `${p} ngày`} onChange={setPeriod} />
      </div>
      {error && <p className="text-danger">{error}</p>}
      {!report || !t ? (
        !error && <SkeletonRows rows={3} />
      ) : t.calls === 0 ? (
        <EmptyState icon={BarChart3} title="Chưa có lượt gọi LLM">
          Token được ghi lại sau mỗi lần Preview hoặc Chạy flow có node LLM Extract.
        </EmptyState>
      ) : (
        <>
          <div className="stat-cards">
            <div className="stat-card">
              <span className="muted">Lượt gọi</span>
              <strong>{t.calls.toLocaleString()}</strong>
            </div>
            <div className="stat-card">
              <span className="muted">Token vào</span>
              <strong>{fmtTokens(t.input_tokens)}</strong>
            </div>
            <div className="stat-card">
              <span className="muted">Token ra</span>
              <strong>{fmtTokens(t.output_tokens)}</strong>
            </div>
            {hasCost && (
              <div className="stat-card">
                <span className="muted">Chi phí (provider báo)</span>
                <strong>{fmtUsd(t.cost_usd)}</strong>
              </div>
            )}
          </div>
          {hasCost && t.rows_without_cost > 0 && (
            <p className="field-hint block">
              {t.rows_without_cost} bản ghi từ provider không trả chi phí — chỉ tính token, không cộng vào chi phí.
            </p>
          )}
          {report.by_day.length > 0 && <DayBars days={report.by_day} />}
          <table className="list-table">
            <thead>
              <tr>
                <th>Provider</th>
                <th>Model</th>
                <th className="num">Lượt gọi</th>
                <th className="num">Token vào</th>
                <th className="num">Token ra</th>
                {hasCost && <th className="num">Chi phí (provider báo)</th>}
              </tr>
            </thead>
            <tbody>
              {report.by_model.map((m) => (
                <tr key={`${m.provider}/${m.model}`}>
                  <td>{m.provider}</td>
                  <td className="mono">{m.model}</td>
                  <td className="num">{m.calls.toLocaleString()}</td>
                  <td className="num">{fmtTokens(m.input_tokens)}</td>
                  <td className="num">{fmtTokens(m.output_tokens)}</td>
                  {hasCost && (
                    <td className="num">{m.rows_without_cost === 0 ? fmtUsd(m.cost_usd) : <span className="muted">—</span>}</td>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  )
}
