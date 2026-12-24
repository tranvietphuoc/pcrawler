import { useMemo, useState, type DragEvent } from 'react'
import { Search } from 'lucide-react'
import { CATEGORY_LABELS, CATEGORY_ORDER, NODE_META } from '../../lib/defaults'
import { NODE_TYPES, type NodeType } from '../../types/flow'

export const DRAG_MIME = 'application/x-pcrawler-node'

export function Palette({ onAdd }: { onAdd: (type: NodeType) => void }) {
  const [q, setQ] = useState('')
  const groups = useMemo(() => {
    const needle = q.trim().toLowerCase()
    const match = (t: NodeType) =>
      !needle || [t, NODE_META[t].title, NODE_META[t].description].some((s) => s.toLowerCase().includes(needle))
    return CATEGORY_ORDER.map((cat) => ({
      cat,
      types: NODE_TYPES.filter((t) => NODE_META[t].category === cat && match(t)),
    })).filter((g) => g.types.length > 0)
  }, [q])

  const onDragStart = (e: DragEvent, type: NodeType) => {
    e.dataTransfer.setData(DRAG_MIME, type)
    e.dataTransfer.effectAllowed = 'move'
  }

  return (
    <aside className="palette">
      <div className="palette-search">
        <Search size={14} />
        <input placeholder="Tìm node…" value={q} onChange={(e) => setQ(e.target.value)} />
      </div>
      <div className="palette-scroll">
        {groups.map(({ cat, types }) => (
          <div key={cat} className="palette-group">
            <div className="palette-group-title">{CATEGORY_LABELS[cat]}</div>
            {types.map((t) => {
              const meta = NODE_META[t]
              const Icon = meta.icon
              return (
                <button
                  type="button"
                  key={t}
                  className="palette-item"
                  draggable
                  onDragStart={(e) => onDragStart(e, t)}
                  onClick={() => onAdd(t)}
                  title={meta.description}
                >
                  <span className="node-icon" style={{ background: meta.color }}>
                    <Icon size={14} color="#fff" />
                  </span>
                  <span className="palette-text">
                    <span className="palette-name">{meta.title}</span>
                    <span className="palette-desc">{meta.description}</span>
                  </span>
                </button>
              )
            })}
          </div>
        ))}
        {groups.length === 0 && <div className="palette-empty">Không tìm thấy node.</div>}
      </div>
      <div className="palette-hint">Kéo thả vào canvas hoặc bấm để thêm</div>
    </aside>
  )
}
