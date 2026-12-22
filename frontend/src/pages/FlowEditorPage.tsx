import { useCallback, useEffect, useMemo, useState } from 'react'
import { Link, useParams } from 'react-router-dom'
import {
  Background,
  Controls,
  MiniMap,
  ReactFlow,
  ReactFlowProvider,
  addEdge,
  useEdgesState,
  useNodesState,
  useReactFlow,
  type Connection,
  type Edge,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { api, attempt } from '../api/client'
import { nodeTypes } from '../components/nodes/FlowNodeView'
import { ConfigPanel } from '../components/panels/ConfigPanel'
import { ExecutionsPanel } from '../components/panels/ExecutionsPanel'
import { PreviewDrawer } from '../components/panels/PreviewDrawer'
import { SelectorPicker, type PickRequest } from '../components/panels/SelectorPicker'
import { SettingsForm } from '../components/panels/SettingsForm'
import type { ScheduleValue } from '../components/panels/ScheduleForm'
import type { PickFn } from '../components/panels/inputs'
import { DEFAULT_SETTINGS, NODE_META, defaultConfig } from '../lib/defaults'
import { canConnect, firstStartUrl, fromCanvas, nextNodeId, toCanvas, type AppNode } from '../lib/graph'
import { NODE_TYPES, type FlowMeta, type FlowSettings, type NodeConfigMap, type NodeType, type PreviewResult } from '../types/flow'

type Tab = 'editor' | 'executions'

interface Notice {
  kind: 'ok' | 'error'
  text: string
}

function Editor({ flowId }: { flowId: number }) {
  const { screenToFlowPosition } = useReactFlow()
  const [nodes, setNodes, onNodesChange] = useNodesState<AppNode>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([])
  const [settings, setSettings] = useState<FlowSettings>(DEFAULT_SETTINGS)
  const [name, setName] = useState('')
  const [description, setDescription] = useState<string | null>(null)
  const [schedule, setSchedule] = useState<ScheduleValue>({ schedule: null, schedule_enabled: false })
  const [meta, setMeta] = useState<FlowMeta | null>(null)
  const [loaded, setLoaded] = useState(false)
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [notice, setNotice] = useState<Notice | null>(null)
  const [busy, setBusy] = useState(false)
  const [tab, setTab] = useState<Tab>('editor')
  const [runCounter, setRunCounter] = useState(0)

  const [pickRequest, setPickRequest] = useState<PickRequest | null>(null)
  const [previewOpen, setPreviewOpen] = useState(false)
  const [previewLoading, setPreviewLoading] = useState(false)
  const [previewError, setPreviewError] = useState<string | null>(null)
  const [preview, setPreview] = useState<PreviewResult | null>(null)

  useEffect(() => {
    void attempt(api.getFlow(flowId)).then((res) => {
      if (!res.ok) {
        setNotice({ kind: 'error', text: res.error })
        return
      }
      const canvas = toCanvas(res.value.definition)
      setNodes(canvas.nodes)
      setEdges(canvas.edges)
      setSettings({ ...DEFAULT_SETTINGS, ...res.value.definition.settings })
      setName(res.value.name)
      setDescription(res.value.description)
      setSchedule({ schedule: res.value.schedule, schedule_enabled: res.value.schedule_enabled })
      setLoaded(true)
    })
    void attempt(api.meta()).then((res) => {
      if (res.ok) setMeta(res.value)
    })
  }, [flowId, setNodes, setEdges])

  const selected = nodes.find((n) => n.id === selectedId) ?? null
  const definition = useCallback(() => fromCanvas(nodes, edges, settings), [nodes, edges, settings])
  const tables = useMemo(
    () => nodes.flatMap((n) => (n.type === 'save' ? [n.data.config.table_name] : [])),
    [nodes],
  )

  const onConnect = useCallback(
    (conn: Connection) => {
      if (!canConnect(nodes, conn.source, conn.target)) return
      setEdges((eds) => addEdge({ ...conn, id: `e_${conn.source}_${conn.target}` }, eds))
    },
    [nodes, setEdges],
  )

  const addNode = (type: NodeType) => {
    const position = screenToFlowPosition({ x: window.innerWidth / 2 - 100, y: window.innerHeight / 2 })
    const id = nextNodeId(nodes, type)
    const node = { id, type, position, data: { config: defaultConfig(type), label: null, stats: null } } as AppNode
    setNodes((nds) => [...nds, node])
    setSelectedId(id)
  }

  const updateSelected = (patch: { config?: NodeConfigMap[NodeType]; label?: string | null }) => {
    if (!selectedId) return
    setNodes((nds) =>
      nds.map((n) => (n.id === selectedId ? ({ ...n, data: { ...n.data, ...patch } } as AppNode) : n)),
    )
  }

  const deleteSelected = () => {
    if (!selectedId) return
    setNodes((nds) => nds.filter((n) => n.id !== selectedId))
    setEdges((eds) => eds.filter((e) => e.source !== selectedId && e.target !== selectedId))
    setSelectedId(null)
  }

  const pick: PickFn = (title, scopeSelector, onPick) => {
    setPickRequest({ title, scopeSelector, onPick, initialUrl: firstStartUrl(nodes) })
  }

  const save = async () => {
    setBusy(true)
    const res = await attempt(api.updateFlow(flowId, { name, description, definition: definition(), ...schedule }))
    setBusy(false)
    setNotice(res.ok ? { kind: 'ok', text: 'Đã lưu.' } : { kind: 'error', text: res.error })
    return res.ok
  }

  const validate = async () => {
    const res = await attempt(api.validate(definition()))
    setNotice(res.ok ? { kind: 'ok', text: 'Flow hợp lệ.' } : { kind: 'error', text: res.error })
  }

  const run = async () => {
    if (!(await save())) return
    const res = await attempt(api.runFlow(flowId))
    if (!res.ok) {
      setNotice({ kind: 'error', text: res.error })
      return
    }
    setNotice({ kind: 'ok', text: `Đã đưa vào hàng đợi: ${res.value.execution_id}` })
    setRunCounter((c) => c + 1)
    setTab('executions')
  }

  const runPreview = async () => {
    setPreviewOpen(true)
    setPreviewLoading(true)
    setPreviewError(null)
    const res = await attempt(api.preview(definition()))
    setPreviewLoading(false)
    if (!res.ok) {
      setPreviewError(res.error)
      return
    }
    setPreview(res.value)
    const stats = res.value.node_stats
    setNodes((nds) => nds.map((n) => ({ ...n, data: { ...n.data, stats: stats[n.id] ?? null } }) as AppNode))
  }

  if (!loaded) {
    return <div className="page">{notice ? <pre className="error">{notice.text}</pre> : 'Đang tải…'}</div>
  }

  return (
    <div className="editor">
      <div className="toolbar">
        <Link to="/">← Flows</Link>
        <input className="name-input" value={name} onChange={(e) => setName(e.target.value)} />
        <div className="tabs">
          <button className={tab === 'editor' ? 'active' : ''} onClick={() => setTab('editor')}>
            Editor
          </button>
          <button className={tab === 'executions' ? 'active' : ''} onClick={() => setTab('executions')}>
            Lần chạy
          </button>
        </div>
        <div className="spacer" />
        {notice && <span className={notice.kind === 'ok' ? 'notice ok' : 'notice err'}>{notice.text}</span>}
        <button onClick={() => void validate()}>Kiểm tra</button>
        <button onClick={() => void runPreview()}>Preview</button>
        <button onClick={() => void save()} disabled={busy}>
          Lưu
        </button>
        <button className="primary" onClick={() => void run()} disabled={busy}>
          Chạy
        </button>
      </div>

      {tab === 'executions' ? (
        <ExecutionsPanel flowId={flowId} tables={tables} refreshKey={runCounter} />
      ) : (
        <div className="editor-main">
          <aside className="palette">
            <div className="section-title">Thêm node</div>
            {NODE_TYPES.map((t) => (
              <button key={t} className="palette-item" style={{ borderLeftColor: NODE_META[t].color }} onClick={() => addNode(t)}>
                <strong>{NODE_META[t].title}</strong>
                <span className="muted">{NODE_META[t].hint}</span>
              </button>
            ))}
          </aside>
          <div className="canvas">
            <ReactFlow
              nodes={nodes}
              edges={edges}
              nodeTypes={nodeTypes}
              onNodesChange={onNodesChange}
              onEdgesChange={onEdgesChange}
              onConnect={onConnect}
              isValidConnection={(c) => canConnect(nodes, c.source, c.target)}
              onNodeClick={(_, node) => setSelectedId(node.id)}
              onPaneClick={() => setSelectedId(null)}
              fitView
            >
              <Background />
              <Controls />
              <MiniMap pannable zoomable />
            </ReactFlow>
          </div>
          <aside className="side-panel">
            {selected ? (
              <ConfigPanel
                key={selected.id}
                node={selected}
                pick={pick}
                onConfigChange={(config) => updateSelected({ config })}
                onLabelChange={(label) => updateSelected({ label })}
                onDelete={deleteSelected}
                llmEnabled={meta ? meta.llm_enabled : null}
              />
            ) : (
              <SettingsForm
                settings={settings}
                onChange={setSettings}
                schedule={schedule}
                timezone={meta?.schedule_timezone ?? null}
                secrets={meta?.secrets ?? []}
                pick={pick}
                onScheduleChange={setSchedule}
              />
            )}
          </aside>
        </div>
      )}

      {tab === 'editor' && previewOpen && (
        <PreviewDrawer
          result={preview}
          loading={previewLoading}
          error={previewError}
          onClose={() => setPreviewOpen(false)}
        />
      )}
      {pickRequest && <SelectorPicker request={pickRequest} onClose={() => setPickRequest(null)} />}
    </div>
  )
}

export function FlowEditorPage() {
  const params = useParams()
  const flowId = Number(params.id)
  if (!Number.isInteger(flowId)) return <div className="page error">Flow id không hợp lệ</div>
  return (
    <ReactFlowProvider>
      <Editor key={flowId} flowId={flowId} />
    </ReactFlowProvider>
  )
}
