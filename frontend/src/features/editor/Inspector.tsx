import { useState } from 'react'
import { Copy, Database, Trash2 } from 'lucide-react'
import { Badge } from '../../components/ui/Badge'
import { Button } from '../../components/ui/Button'
import { Callout, EmptyState } from '../../components/ui/Feedback'
import { Tabs } from '../../components/ui/Tabs'
import { TextInput } from '../../components/ui/form'
import { NODE_META } from '../../lib/defaults'
import type { AppNode } from '../../lib/graph'
import type { NodeConfigMap, NodeType, PreviewResult } from '../../types/flow'
import type { FormContext } from './forms/common'
import { DiscoverForm, FetchForm, FollowForm, PaginateForm, StartForm } from './forms/loadForms'
import { ExtractForm, LlmExtractForm } from './forms/extractForms'
import { DedupeForm, FilterForm, SplitForm, TransformForm } from './forms/processForms'
import { SaveForm, WebhookOutForm } from './forms/outputForms'
import { DataTable } from '../../components/DataTable'

type ConfigChange = (config: NodeConfigMap[NodeType]) => void

function NodeForm({ node, onChange, ctx }: { node: AppNode; onChange: ConfigChange; ctx: FormContext }) {
  switch (node.type) {
    case 'start':
      return <StartForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'fetch':
      return <FetchForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'paginate':
      return <PaginateForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'discover':
      return <DiscoverForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'follow':
      return <FollowForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'extract':
      return <ExtractForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'llm_extract':
      return <LlmExtractForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'filter':
      return <FilterForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'transform':
      return <TransformForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'dedupe':
      return <DedupeForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'split':
      return <SplitForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'save':
      return <SaveForm config={node.data.config} onChange={onChange} ctx={ctx} />
    case 'webhook_out':
      return <WebhookOutForm config={node.data.config} onChange={onChange} ctx={ctx} />
  }
}

interface InspectorProps {
  node: AppNode
  ctx: FormContext
  preview: PreviewResult | null
  onConfigChange: ConfigChange
  onLabelChange: (label: string | null) => void
  onDelete: () => void
  onDuplicate: () => void
}

type Tab = 'config' | 'data'

export function Inspector({ node, ctx, preview, onConfigChange, onLabelChange, onDelete, onDuplicate }: InspectorProps) {
  const [tab, setTab] = useState<Tab>('config')
  const meta = NODE_META[node.type]
  const Icon = meta.icon
  const stats = preview?.node_stats[node.id] ?? null
  const nodeErrors = preview?.errors.filter((e) => e.node_id === node.id) ?? []
  const isSink = meta.category === 'output'

  return (
    <div className="inspector-body">
      <div className="inspector-head">
        <span className="node-icon" style={{ background: meta.color }}>
          <Icon size={16} color="#fff" />
        </span>
        <div className="grow">
          <div className="inspector-title">{node.data.label || meta.title}</div>
          <div className="inspector-sub mono">{node.id}</div>
        </div>
        <Button variant="ghost" size="sm" icon={Copy} onClick={onDuplicate} title="Nhân bản (Ctrl+D)" />
        <Button variant="ghost" size="sm" icon={Trash2} onClick={onDelete} title="Xoá (Delete)" />
      </div>
      <p className="inspector-desc">{meta.description}</p>
      <Tabs<Tab>
        size="sm"
        value={tab}
        onChange={setTab}
        items={[
          { key: 'config', label: 'Cấu hình' },
          { key: 'data', label: <>Dữ liệu {stats && <Badge tone="info">{stats.out}</Badge>}</> },
        ]}
      />
      <div className="inspector-scroll">
        {tab === 'config' ? (
          <>
            {ctx.errors.length > 0 && (
              <Callout tone="danger">
                <ul className="plain-list">
                  {ctx.errors.map((e, i) => (
                    <li key={i}>{e}</li>
                  ))}
                </ul>
              </Callout>
            )}
            <TextInput label="Nhãn hiển thị" value={node.data.label} nullable placeholder={meta.title} onChange={onLabelChange} />
            <NodeForm node={node} onChange={onConfigChange} ctx={ctx} />
          </>
        ) : !stats ? (
          <EmptyState icon={Database} title="Chưa có dữ liệu">
            Bấm Preview để chạy thử flow và xem số liệu của node này.
          </EmptyState>
        ) : (
          <div className="stack">
            <div className="stat-row">
              <div className="stat">
                <span>Vào</span>
                <strong>{stats.in}</strong>
              </div>
              <div className="stat">
                <span>Ra</span>
                <strong>{stats.out}</strong>
              </div>
              <div className="stat">
                <span>Lỗi</span>
                <strong className={stats.errors ? 'text-danger' : ''}>{stats.errors}</strong>
              </div>
            </div>
            {nodeErrors.length > 0 && (
              <Callout tone="danger">
                <ul className="plain-list">
                  {nodeErrors.slice(0, 10).map((e, i) => (
                    <li key={i}>
                      {e.url && <div className="mono small">{e.url}</div>}
                      {e.error}
                    </li>
                  ))}
                </ul>
              </Callout>
            )}
            {isSink && preview && <DataTable rows={preview.records.slice(0, 20)} compact />}
            {!isSink && <p className="field-hint">Bản ghi chi tiết hiển thị ở node đầu ra (Save/Webhook) và tab Preview.</p>}
          </div>
        )}
      </div>
    </div>
  )
}
