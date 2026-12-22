import { useCallback, useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { api, attempt } from '../api/client'
import { emptyDefinition } from '../lib/defaults'
import type { FlowSummary } from '../types/flow'

export function FlowListPage() {
  const navigate = useNavigate()
  const [flows, setFlows] = useState<FlowSummary[]>([])
  const [name, setName] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(true)

  const reload = useCallback(async () => {
    setLoading(true)
    const res = await attempt(api.listFlows())
    setLoading(false)
    if (res.ok) {
      setFlows(res.value)
      setError(null)
    } else {
      setError(res.error)
    }
  }, [])

  useEffect(() => {
    void reload()
  }, [reload])

  const create = async () => {
    const trimmed = name.trim()
    if (!trimmed) return
    const res = await attempt(api.createFlow({ name: trimmed, description: null, definition: emptyDefinition(), schedule: null, schedule_enabled: false }))
    if (!res.ok) {
      setError(res.error)
      return
    }
    navigate(`/flows/${res.value.id}`)
  }

  const remove = async (flow: FlowSummary) => {
    if (!confirm(`Xoá flow "${flow.name}"?`)) return
    const res = await attempt(api.deleteFlow(flow.id))
    if (!res.ok) setError(res.error)
    void reload()
  }

  return (
    <div className="page">
      <h2>Crawler flows</h2>
      <div className="row">
        <input
          className="grow"
          placeholder="Tên flow mới"
          value={name}
          onChange={(e) => setName(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && void create()}
        />
        <button className="primary" onClick={() => void create()} disabled={!name.trim()}>
          Tạo flow
        </button>
      </div>
      {error && <pre className="error">{error}</pre>}
      {loading ? (
        <div className="muted">Đang tải…</div>
      ) : (
        <table className="list-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>Tên</th>
              <th>Cập nhật</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {flows.map((f) => (
              <tr key={f.id}>
                <td>{f.id}</td>
                <td>
                  <Link to={`/flows/${f.id}`}>{f.name}</Link>
                  {f.schedule_enabled && f.schedule && (
                    <span className="badge" title="Lịch chạy">
                      ⏱ {f.schedule}
                    </span>
                  )}
                  {f.description && <div className="muted">{f.description}</div>}
                </td>
                <td>{new Date(f.updated_at).toLocaleString()}</td>
                <td className="right">
                  <button className="ghost danger" onClick={() => void remove(f)}>
                    Xoá
                  </button>
                </td>
              </tr>
            ))}
            {flows.length === 0 && (
              <tr>
                <td colSpan={4} className="muted">
                  Chưa có flow nào.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      )}
    </div>
  )
}
