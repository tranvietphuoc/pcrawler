import { useCallback, useEffect, useMemo, useRef, useState, type DragEvent } from 'react'
import { Link, useBlocker, useParams } from 'react-router-dom'
import {
  Background,
  BackgroundVariant,
  Controls,
  MiniMap,
  Panel,
  ReactFlow,
  ReactFlowProvider,
  addEdge,
  useEdgesState,
  useNodesState,
  useReactFlow,
  type Connection,
  type Edge,
  type OnConnectEnd,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import {
  ArrowLeft,
  CheckCircle2,
  FileJson,
  LayoutGrid,
  Maximize,
  Play,
  Redo2,
  Save,
  Settings2,
  Undo2,
  Zap,
} from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Button } from '../../components/ui/Button'
import { Dialog } from '../../components/ui/Dialog'
import { Callout, SkeletonRows } from '../../components/ui/Feedback'
import { useToast } from '../../components/ui/feedback-context'
import type { PickFn } from '../../components/ui/form'
import { DEFAULT_SETTINGS, NODE_META, defaultConfig } from '../../lib/defaults'
import { downloadJson } from '../../lib/files'
import {
  canConnect,
  edgeId,
  firstStartUrl,
  fromCanvas,
  issuesByNode,
  nextNodeId,
  toCanvas,
  type AppNode,
} from '../../lib/graph'
import { autoLayout } from '../../lib/layout'
import { loadPreviewLimits } from '../../lib/prefs'
import {
  ALLOWED_EDGES,
  type FlowMeta,
  type FlowSettings,
  type NodeConfigMap,
  type NodeType,
  type PreviewResult,
  type ValidationIssue,
} from '../../types/flow'
import { BottomPanel, type BottomTab } from './BottomPanel'
import { ConnectMenu } from './ConnectMenu'
import { FlowSettingsPanel, type FlowInfo, type ScheduleValue } from './FlowSettingsPanel'
import { nodeTypes } from './FlowNodeView'
import { FIELD_LIST_ID } from './forms/common'
import { Inspector } from './Inspector'
import { DRAG_MIME, Palette } from './Palette'
import { SelectorPicker, type PickRequest } from './SelectorPicker'
import { fingerprint, useHistory } from './useHistory'

interface ConnectMenuState {
  x: number
  y: number
  fromId: string
  options: readonly NodeType[]
}

interface Clipboard {
  nodes: AppNode[]
  edges: Edge[]
}

function isEditableTarget(target: EventTarget | null): boolean {
  return target instanceof HTMLElement && (target.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName))
}

function Editor({ flowId }: { flowId: number }) {
  const toast = useToast()
  const { screenToFlowPosition, fitView } = useReactFlow<AppNode>()
  const [nodes, setNodes, onNodesChange] = useNodesState<AppNode>([])
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([])
  const [settings, setSettings] = useState<FlowSettings>(DEFAULT_SETTINGS)
  const [info, setInfo] = useState<FlowInfo>({ name: '', description: null })
  const [schedule, setSchedule] = useState<ScheduleValue>({ schedule: null, schedule_enabled: false })
  const [meta, setMeta] = useState<FlowMeta | null>(null)
  const [tables, setTables] = useState<string[]>([])
  const [loadError, setLoadError] = useState<string | null>(null)
  const [loaded, setLoaded] = useState(false)
  const [savedFp, setSavedFp] = useState('')
  const [selectedId, setSelectedId] = useState<string | null>(null)
  const [busy, setBusy] = useState<'save' | 'run' | 'validate' | null>(null)
  const [globalIssues, setGlobalIssues] = useState<string[]>([])

  const [pickRequest, setPickRequest] = useState<PickRequest | null>(null)
  const [connectMenu, setConnectMenu] = useState<ConnectMenuState | null>(null)
  const [bottomTab, setBottomTab] = useState<BottomTab>('preview')
  const [bottomOpen, setBottomOpen] = useState(false)
  const [preview, setPreview] = useState<PreviewResult | null>(null)
  const [previewLoading, setPreviewLoading] = useState(false)
  const [runsKey, setRunsKey] = useState(0)
  const clipboard = useRef<Clipboard | null>(null)

  // ------------------------------------------------------------- loading

  useEffect(() => {
    void attempt(api.getFlow(flowId)).then((res) => {
      if (!res.ok) {
        setLoadError(res.error)
        return
      }
      const canvas = toCanvas(res.value.definition)
      const nextSettings = { ...DEFAULT_SETTINGS, ...res.value.definition.settings }
      const nextInfo = { name: res.value.name, description: res.value.description }
      const nextSchedule = { schedule: res.value.schedule, schedule_enabled: res.value.schedule_enabled }
      setNodes(canvas.nodes)
      setEdges(canvas.edges)
      setSettings(nextSettings)
      setInfo(nextInfo)
      setSchedule(nextSchedule)
      setSavedFp(fingerprint(canvas.nodes, canvas.edges) + JSON.stringify([nextSettings, nextInfo, nextSchedule]))
      setLoaded(true)
    })
    void attempt(api.meta()).then((res) => res.ok && setMeta(res.value))
    void attempt(api.listTables()).then((res) => res.ok && setTables(res.value))
  }, [flowId, setNodes, setEdges])

  const currentFp = useMemo(
    () => fingerprint(nodes, edges) + JSON.stringify([settings, info, schedule]),
    [nodes, edges, settings, info, schedule],
  )
  const dirty = loaded && currentFp !== savedFp

  // Warn before leaving with unsaved changes (in-app navigation and tab close)
  const blocker = useBlocker(({ currentLocation, nextLocation }) => dirty && currentLocation.pathname !== nextLocation.pathname)
  useEffect(() => {
    if (!dirty) return
    const onBeforeUnload = (e: BeforeUnloadEvent) => e.preventDefault()
    window.addEventListener('beforeunload', onBeforeUnload)
    return () => window.removeEventListener('beforeunload', onBeforeUnload)
  }, [dirty])

  const applySnapshot = useCallback(
    (s: { nodes: AppNode[]; edges: Edge[] }) => {
      setNodes(s.nodes)
      setEdges(s.edges)
    },
    [setNodes, setEdges],
  )
  const history = useHistory(nodes, edges, applySnapshot, loaded)

  // ---------------------------------------------------------------- graph

  const definition = useCallback(() => fromCanvas(nodes, edges, settings), [nodes, edges, settings])
  const selected = nodes.find((n) => n.id === selectedId) ?? null
  const saveTables = useMemo(() => nodes.flatMap((n) => (n.type === 'save' ? [n.data.config.table_name] : [])), [nodes])

  const fieldSuggestions = useMemo(() => {
    const names = new Set<string>(['source_url'])
    for (const n of nodes) {
      if (n.type === 'extract') n.data.config.fields.forEach((f) => names.add(f.name))
      if (n.type === 'llm_extract') n.data.config.fields.forEach((f) => names.add(f.name))
      if (n.type === 'transform')
        n.data.config.operations.forEach((op) => {
          names.add(op.field)
          if (op.to) names.add(op.to)
        })
    }
    preview?.records.forEach((r) => Object.keys(r).forEach((k) => names.add(k)))
    return Array.from(names).filter(Boolean).sort()
  }, [nodes, preview])

  const makeNode = (type: NodeType, position: { x: number; y: number }, taken: string[]): AppNode =>
    ({
      id: nextNodeId(taken, type),
      type,
      position,
      selected: true,
      data: { config: defaultConfig(type), label: null, stats: null, errors: [] },
    }) as AppNode

  const insertNode = (type: NodeType, position: { x: number; y: number }, connectFrom?: string) => {
    const node = makeNode(type, position, nodes.map((n) => n.id))
    setNodes((nds) => [...nds.map((n) => ({ ...n, selected: false })), node])
    if (connectFrom) setEdges((eds) => addEdge({ id: edgeId(connectFrom, node.id), source: connectFrom, target: node.id }, eds))
    setSelectedId(node.id)
    return node
  }

  const addFromPalette = (type: NodeType) => {
    const center = screenToFlowPosition({ x: window.innerWidth / 2, y: window.innerHeight / 2 - 60 })
    // Auto-connect to the selected node when the edge is allowed
    const from = selected && ALLOWED_EDGES[selected.type].includes(type) ? selected : null
    const position = from ? { x: from.position.x, y: from.position.y + 150 } : { x: center.x - 120, y: center.y }
    insertNode(type, position, from?.id)
  }

  const onDrop = (e: DragEvent) => {
    e.preventDefault()
    const type = e.dataTransfer.getData(DRAG_MIME)
    if (!(type in NODE_META)) return
    const position = screenToFlowPosition({ x: e.clientX - 120, y: e.clientY - 30 })
    insertNode(type as NodeType, position)
  }

  const onConnect = useCallback(
    (conn: Connection) => {
      if (!canConnect(nodes, conn.source, conn.target)) return
      setEdges((eds) => addEdge({ ...conn, id: edgeId(conn.source, conn.target) }, eds))
    },
    [nodes, setEdges],
  )

  const onConnectEnd: OnConnectEnd = useCallback((event, state) => {
    if (state.isValid || !state.fromNode || state.toNode) return
    const fromType = state.fromNode.type as NodeType | undefined
    if (!fromType || !(fromType in ALLOWED_EDGES)) return
    const options = ALLOWED_EDGES[fromType]
    if (options.length === 0) return
    const point = 'changedTouches' in event ? event.changedTouches[0] : event
    setConnectMenu({ x: point.clientX, y: point.clientY, fromId: state.fromNode.id, options })
  }, [])

  const updateSelected = (patch: { config?: NodeConfigMap[NodeType]; label?: string | null }) => {
    if (!selectedId) return
    setNodes((nds) => nds.map((n) => (n.id === selectedId ? ({ ...n, data: { ...n.data, ...patch, errors: [] } } as AppNode) : n)))
  }

  const deleteNodes = (ids: Set<string>) => {
    setNodes((nds) => nds.filter((n) => !ids.has(n.id)))
    setEdges((eds) => eds.filter((e) => !ids.has(e.source) && !ids.has(e.target)))
    setSelectedId(null)
  }

  const copySelection = () => {
    const sel = nodes.filter((n) => n.selected)
    if (sel.length === 0) return false
    const ids = new Set(sel.map((n) => n.id))
    clipboard.current = { nodes: sel, edges: edges.filter((e) => ids.has(e.source) && ids.has(e.target)) }
    return true
  }

  const paste = () => {
    const clip = clipboard.current
    if (!clip) return
    const taken = nodes.map((n) => n.id)
    const idMap = new Map<string, string>()
    const created = clip.nodes.map((n) => {
      const id = nextNodeId(taken, n.type)
      taken.push(id)
      idMap.set(n.id, id)
      return {
        ...n,
        id,
        selected: true,
        position: { x: n.position.x + 40, y: n.position.y + 40 },
        data: { ...n.data, config: structuredClone(n.data.config), stats: null, errors: [] },
      } as AppNode
    })
    const createdEdges = clip.edges.map((e) => {
      const source = idMap.get(e.source) ?? e.source
      const target = idMap.get(e.target) ?? e.target
      return { id: edgeId(source, target), source, target }
    })
    setNodes((nds) => [...nds.map((n) => ({ ...n, selected: false })), ...created])
    setEdges((eds) => [...eds, ...createdEdges])
    clipboard.current = { nodes: created, edges: createdEdges }
    setSelectedId(created.length === 1 ? created[0].id : null)
  }

  const duplicate = () => {
    if (copySelection()) paste()
  }

  const layout = () => {
    setNodes((nds) => autoLayout(nds, edges))
    window.setTimeout(() => void fitView({ padding: 0.2, duration: 300 }), 50)
  }

  // ------------------------------------------------------------ actions

  const applyIssues = (issues: ValidationIssue[]) => {
    const byNode = issuesByNode(issues, nodes.map((n) => n.id))
    setNodes((nds) => nds.map((n) => ({ ...n, data: { ...n.data, errors: byNode[n.id] ?? [] } }) as AppNode))
    setGlobalIssues(byNode[''] ?? [])
    const first = nodes.find((n) => byNode[n.id])
    if (first) setSelectedId(first.id)
  }

  const clearIssues = () => {
    setNodes((nds) => nds.map((n) => (n.data.errors.length ? ({ ...n, data: { ...n.data, errors: [] } } as AppNode) : n)))
    setGlobalIssues([])
  }

  const save = async (): Promise<boolean> => {
    if (!info.name.trim()) {
      toast.error('Tên flow không được để trống')
      return false
    }
    setBusy('save')
    const res = await attempt(api.updateFlow(flowId, { name: info.name, description: info.description, definition: definition(), ...schedule }))
    setBusy(null)
    if (!res.ok) {
      if (res.issues.length) applyIssues(res.issues)
      toast.error(res.issues.length ? `Flow có ${res.issues.length} lỗi cấu hình` : res.error)
      return false
    }
    clearIssues()
    setSavedFp(currentFp)
    toast.success('Đã lưu')
    return true
  }

  const validate = async () => {
    setBusy('validate')
    const res = await attempt(api.validate(definition()))
    setBusy(null)
    if (res.ok) {
      clearIssues()
      toast.success('Flow hợp lệ')
    } else {
      if (res.issues.length) applyIssues(res.issues)
      toast.error(res.issues.length ? `Flow có ${res.issues.length} lỗi cấu hình` : res.error)
    }
  }

  const runPreview = async () => {
    setBottomOpen(true)
    setBottomTab('preview')
    setPreviewLoading(true)
    const res = await attempt(api.preview(definition(), loadPreviewLimits()))
    setPreviewLoading(false)
    if (!res.ok) {
      if (res.issues.length) applyIssues(res.issues)
      toast.error(res.issues.length ? `Flow có ${res.issues.length} lỗi cấu hình` : res.error)
      return
    }
    clearIssues()
    setPreview(res.value)
    const stats = res.value.node_stats
    setNodes((nds) => nds.map((n) => ({ ...n, data: { ...n.data, stats: stats[n.id] ?? null } }) as AppNode))
    if (res.value.errors.length) toast.info(`Preview xong, ${res.value.errors.length} lỗi — xem tab Lỗi`)
  }

  const run = async () => {
    if (dirty && !(await save())) return
    setBusy('run')
    const res = await attempt(api.runFlow(flowId))
    setBusy(null)
    if (!res.ok) {
      toast.error(res.error)
      return
    }
    toast.success('Đã đưa vào hàng đợi')
    setRunsKey((k) => k + 1)
    setBottomOpen(true)
    setBottomTab('runs')
  }

  const exportJson = () =>
    downloadJson(`${info.name || 'flow'}.json`, {
      name: info.name,
      description: info.description,
      definition: definition(),
      ...schedule,
    })

  // Keyboard shortcuts (ignored while typing in form fields)
  const handlers = useRef({ save, runPreview, duplicate, paste, copySelection, undo: history.undo, redo: history.redo })
  useEffect(() => {
    handlers.current = { save, runPreview, duplicate, paste, copySelection, undo: history.undo, redo: history.redo }
  })
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const mod = e.ctrlKey || e.metaKey
      if (!mod) return
      const key = e.key.toLowerCase()
      if (key === 's') {
        e.preventDefault()
        void handlers.current.save()
        return
      }
      if (key === 'enter') {
        e.preventDefault()
        void handlers.current.runPreview()
        return
      }
      if (isEditableTarget(e.target)) return
      if (key === 'z') {
        e.preventDefault()
        if (e.shiftKey) handlers.current.redo()
        else handlers.current.undo()
      } else if (key === 'y') {
        e.preventDefault()
        handlers.current.redo()
      } else if (key === 'c') {
        handlers.current.copySelection()
      } else if (key === 'v') {
        e.preventDefault()
        handlers.current.paste()
      } else if (key === 'd') {
        e.preventDefault()
        handlers.current.duplicate()
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const pick: PickFn = (title, scopeSelector, onPick) => {
    setPickRequest({ title, scopeSelector, onPick, initialUrl: firstStartUrl(nodes) })
  }

  // ------------------------------------------------------------- render

  if (loadError) {
    return (
      <div className="page">
        <Callout tone="danger">{loadError}</Callout>
        <Link to="/">← Về danh sách flow</Link>
      </div>
    )
  }
  if (!loaded) {
    return (
      <div className="page">
        <SkeletonRows rows={6} />
      </div>
    )
  }

  const ctx = {
    pick,
    llmEnabled: meta ? meta.llm_enabled : null,
    tables,
    previewRecords: preview?.records ?? [],
    errors: selected?.data.errors ?? [],
  }

  return (
    <div className="editor">
      <div className="editor-bar">
        <Link to="/" className="icon-link" title="Về danh sách">
          <ArrowLeft size={18} />
        </Link>
        <input className="title-input" value={info.name} onChange={(e) => setInfo({ ...info, name: e.target.value })} />
        <span className={`save-state ${dirty ? 'dirty' : ''}`}>{dirty ? '● Chưa lưu' : 'Đã lưu'}</span>
        <div className="grow" />
        <div className="btn-group">
          <Button variant="ghost" size="sm" icon={Undo2} disabled={!history.canUndo} onClick={history.undo} title="Hoàn tác (Ctrl+Z)" />
          <Button variant="ghost" size="sm" icon={Redo2} disabled={!history.canRedo} onClick={history.redo} title="Làm lại (Ctrl+Shift+Z)" />
        </div>
        <Button variant="ghost" size="sm" icon={FileJson} onClick={exportJson} title="Xuất flow ra JSON" />
        <Button
          variant={selectedId === null ? 'secondary' : 'ghost'}
          size="sm"
          icon={Settings2}
          onClick={() => {
            setSelectedId(null)
            setNodes((nds) => nds.map((n) => ({ ...n, selected: false })))
          }}
        >
          Cài đặt flow
        </Button>
        <Button size="sm" icon={CheckCircle2} loading={busy === 'validate'} onClick={() => void validate()}>
          Kiểm tra
        </Button>
        <Button size="sm" icon={Zap} loading={previewLoading} onClick={() => void runPreview()} title="Ctrl+Enter">
          Preview
        </Button>
        <Button size="sm" icon={Save} loading={busy === 'save'} disabled={!dirty} onClick={() => void save()} title="Ctrl+S">
          Lưu
        </Button>
        <Button size="sm" variant="primary" icon={Play} loading={busy === 'run'} onClick={() => void run()}>
          Chạy
        </Button>
      </div>

      <div className="editor-main">
        <Palette onAdd={addFromPalette} />
        <div className="editor-center">
          <div className="canvas" onDrop={onDrop} onDragOver={(e) => e.preventDefault()}>
            <ReactFlow
              nodes={nodes}
              edges={edges}
              nodeTypes={nodeTypes}
              onNodesChange={onNodesChange}
              onEdgesChange={onEdgesChange}
              onConnect={onConnect}
              onConnectEnd={onConnectEnd}
              isValidConnection={(c) => canConnect(nodes, c.source, c.target)}
              onSelectionChange={({ nodes: sel }) => setSelectedId(sel.length === 1 ? sel[0].id : null)}
              onNodesDelete={() => setSelectedId(null)}
              deleteKeyCode={['Delete', 'Backspace']}
              multiSelectionKeyCode={['Shift', 'Meta', 'Control']}
              snapToGrid
              snapGrid={[10, 10]}
              defaultEdgeOptions={{ type: 'smoothstep', animated: false }}
              fitView
              fitViewOptions={{ padding: 0.2 }}
              proOptions={{ hideAttribution: true }}
            >
              <Background variant={BackgroundVariant.Dots} gap={16} size={1} />
              <Controls showInteractive={false} />
              <MiniMap pannable zoomable nodeColor={(n) => NODE_META[n.type as NodeType]?.color ?? '#94a3b8'} />
              <Panel position="top-right" className="canvas-tools">
                <Button size="sm" icon={LayoutGrid} onClick={layout} title="Tự sắp xếp">
                  Sắp xếp
                </Button>
                <Button size="sm" icon={Maximize} onClick={() => void fitView({ padding: 0.2, duration: 300 })} title="Vừa khung" />
              </Panel>
              {globalIssues.length > 0 && (
                <Panel position="top-left">
                  <Callout tone="danger">
                    <ul className="plain-list">
                      {globalIssues.map((m, i) => (
                        <li key={i}>{m}</li>
                      ))}
                    </ul>
                  </Callout>
                </Panel>
              )}
            </ReactFlow>
          </div>
          <BottomPanel
            tab={bottomTab}
            onTabChange={setBottomTab}
            open={bottomOpen}
            onToggle={setBottomOpen}
            preview={preview}
            previewLoading={previewLoading}
            flowId={flowId}
            tables={saveTables}
            runsKey={runsKey}
            onSelectNode={(id) => {
              setSelectedId(id)
              setNodes((nds) => nds.map((n) => ({ ...n, selected: n.id === id })))
            }}
          />
        </div>
        <aside className="inspector">
          {selected ? (
            <Inspector
              key={selected.id}
              node={selected}
              ctx={ctx}
              preview={preview}
              onConfigChange={(config) => updateSelected({ config })}
              onLabelChange={(label) => updateSelected({ label })}
              onDelete={() => deleteNodes(new Set([selected.id]))}
              onDuplicate={duplicate}
            />
          ) : (
            <FlowSettingsPanel
              info={info}
              onInfoChange={setInfo}
              settings={settings}
              onChange={setSettings}
              schedule={schedule}
              onScheduleChange={setSchedule}
              timezone={meta?.schedule_timezone ?? null}
              secrets={meta?.secrets ?? []}
              emailEnabled={meta?.email_enabled ?? false}
              pick={pick}
            />
          )}
        </aside>
      </div>

      <datalist id={FIELD_LIST_ID}>
        {fieldSuggestions.map((f) => (
          <option key={f} value={f} />
        ))}
      </datalist>

      {connectMenu && (
        <ConnectMenu
          x={connectMenu.x}
          y={connectMenu.y}
          options={connectMenu.options}
          onClose={() => setConnectMenu(null)}
          onPick={(type) => {
            insertNode(type, screenToFlowPosition({ x: connectMenu.x - 120, y: connectMenu.y }), connectMenu.fromId)
            setConnectMenu(null)
          }}
        />
      )}
      {pickRequest && <SelectorPicker request={pickRequest} onClose={() => setPickRequest(null)} />}
      {blocker.state === 'blocked' && (
        <Dialog
          title="Thay đổi chưa được lưu"
          size="sm"
          onClose={() => blocker.reset()}
          footer={
            <>
              <Button onClick={() => blocker.reset()}>Ở lại</Button>
              <Button variant="danger" onClick={() => blocker.proceed()}>
                Rời đi, bỏ thay đổi
              </Button>
              <Button
                variant="primary"
                onClick={() =>
                  void save().then((ok) => {
                    if (ok) blocker.proceed()
                  })
                }
              >
                Lưu và rời đi
              </Button>
            </>
          }
        >
          <p>Flow có thay đổi chưa lưu. Bạn muốn làm gì?</p>
        </Dialog>
      )}
    </div>
  )
}

export function EditorPage() {
  const params = useParams()
  const flowId = Number(params.id)
  if (!Number.isInteger(flowId)) return <div className="page">Flow id không hợp lệ</div>
  return (
    <ReactFlowProvider>
      <Editor key={flowId} flowId={flowId} />
    </ReactFlowProvider>
  )
}
