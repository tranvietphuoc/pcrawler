import { useState, type CSSProperties } from 'react'
import { Handle, Position, useReactFlow, type NodeProps } from '@xyflow/react'
import { AlertTriangle } from 'lucide-react'
import { NODE_META } from '../../lib/defaults'
import { summarize, type AppNode } from '../../lib/graph'
import { ALLOWED_EDGES } from '../../types/flow'

export function FlowNodeView(props: NodeProps<AppNode>) {
  const meta = NODE_META[props.type]
  const Icon = meta.icon
  const { stats, errors, label } = props.data
  const { updateNodeData } = useReactFlow<AppNode>()
  const [editing, setEditing] = useState(false)
  const hasTarget = props.type !== 'start'
  const hasSource = ALLOWED_EDGES[props.type].length > 0

  return (
    <div
      className={`flow-node ${props.selected ? 'selected' : ''} ${errors.length ? 'has-error' : ''}`}
      style={{ '--node-color': meta.color } as CSSProperties}
    >
      {hasTarget && <Handle type="target" position={Position.Top} />}
      <div className="flow-node-head">
        <span className="node-icon" style={{ background: meta.color }}>
          <Icon size={14} color="#fff" />
        </span>
        <div className="flow-node-titles" onDoubleClick={() => setEditing(true)} title="Nhấp đúp để đổi tên">
          {editing ? (
            <input
              className="flow-node-rename nodrag"
              autoFocus
              defaultValue={label ?? ''}
              placeholder={meta.title}
              onBlur={(e) => {
                updateNodeData(props.id, { label: e.target.value.trim() || null })
                setEditing(false)
              }}
              onKeyDown={(e) => {
                if (e.key === 'Enter') e.currentTarget.blur()
                if (e.key === 'Escape') setEditing(false)
                e.stopPropagation()
              }}
            />
          ) : (
            <span className="flow-node-title">{label || meta.title}</span>
          )}
          <span className="flow-node-type">{label ? meta.title : props.id}</span>
        </div>
        {errors.length > 0 && (
          <span className="flow-node-error" title={errors.join('\n')}>
            <AlertTriangle size={14} />
          </span>
        )}
      </div>
      <div className="flow-node-summary">{summarize(props.type, props.data.config)}</div>
      {stats && (
        <div className="flow-node-stats">
          <span className="pill">vào {stats.in}</span>
          <span className="pill">ra {stats.out}</span>
          {stats.errors > 0 && <span className="pill pill-danger">lỗi {stats.errors}</span>}
        </div>
      )}
      {hasSource && <Handle type="source" position={Position.Bottom} />}
    </div>
  )
}

export const nodeTypes = {
  start: FlowNodeView,
  fetch: FlowNodeView,
  paginate: FlowNodeView,
  discover: FlowNodeView,
  extract: FlowNodeView,
  llm_extract: FlowNodeView,
  follow: FlowNodeView,
  filter: FlowNodeView,
  transform: FlowNodeView,
  dedupe: FlowNodeView,
  split: FlowNodeView,
  save: FlowNodeView,
  webhook_out: FlowNodeView,
}
