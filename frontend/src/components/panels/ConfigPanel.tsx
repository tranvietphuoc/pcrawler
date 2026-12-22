import type { NodeConfigMap, NodeType } from '../../types/flow'
import { NODE_META } from '../../lib/defaults'
import type { AppNode } from '../../lib/graph'
import { TextInput, type PickFn } from './inputs'
import { ExtractForm, FetchForm, FollowForm, PaginateForm, SaveForm, StartForm } from './NodeForms'

interface ConfigPanelProps {
  node: AppNode
  onConfigChange: (config: NodeConfigMap[NodeType]) => void
  onLabelChange: (label: string | null) => void
  onDelete: () => void
  pick: PickFn
}

function NodeForm({ node, onConfigChange, pick }: Pick<ConfigPanelProps, 'node' | 'onConfigChange' | 'pick'>) {
  switch (node.type) {
    case 'start':
      return <StartForm config={node.data.config} onChange={onConfigChange} pick={pick} />
    case 'fetch':
      return <FetchForm config={node.data.config} onChange={onConfigChange} pick={pick} />
    case 'paginate':
      return <PaginateForm config={node.data.config} onChange={onConfigChange} pick={pick} />
    case 'extract':
      return <ExtractForm config={node.data.config} onChange={onConfigChange} pick={pick} />
    case 'follow':
      return <FollowForm config={node.data.config} onChange={onConfigChange} pick={pick} />
    case 'save':
      return <SaveForm config={node.data.config} onChange={onConfigChange} pick={pick} />
  }
}

export function ConfigPanel({ node, onConfigChange, onLabelChange, onDelete, pick }: ConfigPanelProps) {
  const meta = NODE_META[node.type]
  return (
    <div className="panel-body">
      <div className="panel-title" style={{ borderColor: meta.color }}>
        <strong>{meta.title}</strong> <span className="muted">{node.id}</span>
        <button className="ghost danger right" onClick={onDelete}>
          Xoá node
        </button>
      </div>
      <TextInput label="Nhãn" value={node.data.label} nullable onChange={onLabelChange} />
      <NodeForm node={node} onConfigChange={onConfigChange} pick={pick} />
    </div>
  )
}
