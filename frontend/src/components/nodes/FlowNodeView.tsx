import { Handle, Position, type NodeProps } from '@xyflow/react'
import { NODE_META } from '../../lib/defaults'
import { summarize, type AppNode } from '../../lib/graph'

export function FlowNodeView(props: NodeProps<AppNode>) {
  const meta = NODE_META[props.type]
  const stats = props.data.stats
  return (
    <div className={`flow-node${props.selected ? ' selected' : ''}`}>
      {props.type !== 'start' && <Handle type="target" position={Position.Top} />}
      <div className="flow-node-header" style={{ background: meta.color }}>
        <span>{meta.title}</span>
        <span className="flow-node-id">{props.id}</span>
      </div>
      <div className="flow-node-body">
        {props.data.label && <div className="flow-node-label">{props.data.label}</div>}
        <div className="flow-node-summary">{summarize(props.type, props.data.config)}</div>
        {stats && (
          <div className="flow-node-stats">
            <span className="badge">in {stats.in}</span>
            <span className="badge">out {stats.out}</span>
            {stats.errors > 0 && <span className="badge danger">lỗi {stats.errors}</span>}
          </div>
        )}
      </div>
      {props.type !== 'save' && <Handle type="source" position={Position.Bottom} />}
    </div>
  )
}

export const nodeTypes = {
  start: FlowNodeView,
  fetch: FlowNodeView,
  paginate: FlowNodeView,
  extract: FlowNodeView,
  follow: FlowNodeView,
  save: FlowNodeView,
}
