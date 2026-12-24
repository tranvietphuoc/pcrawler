import { useEffect } from 'react'
import { NODE_META } from '../../lib/defaults'
import type { NodeType } from '../../types/flow'

interface ConnectMenuProps {
  x: number
  y: number
  options: readonly NodeType[]
  onPick: (type: NodeType) => void
  onClose: () => void
}

/** Shown when a connection is dropped on empty canvas: create + connect a next node. */
export function ConnectMenu({ x, y, options, onPick, onClose }: ConnectMenuProps) {
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose()
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])

  return (
    <>
      <div className="popover-backdrop" onMouseDown={onClose} />
      <div className="connect-menu" style={{ left: x, top: y }}>
        <div className="connect-menu-title">Thêm node tiếp theo</div>
        {options.map((t) => {
          const meta = NODE_META[t]
          const Icon = meta.icon
          return (
            <button type="button" key={t} className="connect-menu-item" onClick={() => onPick(t)}>
              <span className="node-icon sm" style={{ background: meta.color }}>
                <Icon size={12} color="#fff" />
              </span>
              {meta.title}
            </button>
          )
        })}
      </div>
    </>
  )
}
