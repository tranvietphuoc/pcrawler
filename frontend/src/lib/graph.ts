import type { Edge, Node } from '@xyflow/react'
import type {
  FlowDefinition,
  FlowNodeDef,
  FlowSettings,
  NodeConfigMap,
  NodeStat,
  NodeType,
  ValidationIssue,
} from '../types/flow'
import { ALLOWED_EDGES } from '../types/flow'

// React Flow node data must be a `type` (index-signature compatible), not an interface.
export type FlowNodeData<T extends NodeType> = {
  config: NodeConfigMap[T]
  label: string | null
  stats: NodeStat | null
  errors: string[]
}

export type AppNode = { [T in NodeType]: Node<FlowNodeData<T>, T> }[NodeType]

export function edgeId(source: string, target: string): string {
  return `e_${source}_${target}`
}

export function toCanvas(def: FlowDefinition): { nodes: AppNode[]; edges: Edge[] } {
  const nodes = def.nodes.map(
    (n) =>
      ({
        id: n.id,
        type: n.type,
        position: n.position,
        data: { config: n.config, label: n.label, stats: null, errors: [] },
      }) as AppNode,
  )
  const edges: Edge[] = def.edges.map((e) => ({
    id: e.id ?? edgeId(e.source, e.target),
    source: e.source,
    target: e.target,
  }))
  return { nodes, edges }
}

export function fromCanvas(nodes: AppNode[], edges: Edge[], settings: FlowSettings): FlowDefinition {
  return {
    nodes: nodes.map(
      (n) =>
        ({
          id: n.id,
          type: n.type,
          label: n.data.label,
          position: { x: Math.round(n.position.x), y: Math.round(n.position.y) },
          config: n.data.config,
        }) as FlowNodeDef,
    ),
    edges: edges.map((e) => ({ id: e.id, source: e.source, target: e.target })),
    settings,
  }
}

export function canConnect(nodes: AppNode[], source: string, target: string): boolean {
  if (source === target) return false
  const src = nodes.find((n) => n.id === source)
  const dst = nodes.find((n) => n.id === target)
  if (!src || !dst) return false
  return ALLOWED_EDGES[src.type].includes(dst.type)
}

export function nextNodeId(taken: Iterable<string>, type: NodeType): string {
  const ids = new Set(taken)
  let i = 1
  while (ids.has(`${type}_${i}`)) i += 1
  return `${type}_${i}`
}

/** First concrete URL from the start node, used as the default page for the selector picker. */
export function firstStartUrl(nodes: AppNode[]): string {
  for (const n of nodes) {
    if (n.type === 'start') {
      const cfg = n.data.config
      if (cfg.urls.length > 0) return cfg.urls[0]
      if (cfg.url_pattern && cfg.ids.length > 0) return cfg.url_pattern.replace('{id}', cfg.ids[0])
    }
  }
  return ''
}

/**
 * Map 422 issues to node ids: loc like ["body","definition","nodes",3,"config",...].
 * Issues not tied to a node are returned under the "" key.
 */
export function issuesByNode(issues: ValidationIssue[], nodeIds: string[]): Record<string, string[]> {
  const out: Record<string, string[]> = {}
  for (const issue of issues) {
    const idx = issue.loc.indexOf('nodes')
    const nodeIndex = idx >= 0 ? issue.loc[idx + 1] : undefined
    const id = typeof nodeIndex === 'number' ? (nodeIds[nodeIndex] ?? '') : ''
    // Path inside the node, minus the discriminator segment pydantic adds ("fetch", "extract"…)
    const rest = idx >= 0 ? issue.loc.slice(idx + 2).filter((p) => typeof p === 'number' || p !== 'config') : issue.loc
    const where = rest.filter((p) => typeof p === 'number' || !(p in ALLOWED_EDGES)).join('.')
    const msg = where ? `${where}: ${issue.msg}` : issue.msg
    ;(out[id] ??= []).push(msg)
  }
  return out
}

export function summarize(type: NodeType, config: NodeConfigMap[NodeType]): string {
  switch (type) {
    case 'start': {
      const c = config as NodeConfigMap['start']
      const parts: string[] = []
      if (c.urls.length) parts.push(`${c.urls.length} URL`)
      if (c.url_pattern) parts.push(`pattern × ${c.ids.length}`)
      if (c.sitemap_url) parts.push('sitemap')
      if (c.from_table) parts.push(`bảng ${c.from_table}.${c.from_column ?? '?'}`)
      return parts.join(' + ') || 'chưa có URL'
    }
    case 'fetch': {
      const c = config as NodeConfigMap['fetch']
      const extras = [
        c.method !== 'GET' ? c.method : null,
        c.actions.length ? `${c.actions.length} thao tác` : null,
        c.capture_json_url_contains ? 'bắt XHR' : null,
      ].filter(Boolean)
      return [`render: ${c.render}`, ...extras].join(' · ')
    }
    case 'paginate': {
      const c = config as NodeConfigMap['paginate']
      const how = c.mode === 'next_selector' ? c.next_selector : c.url_template
      return `${how ?? ''} (≤ ${c.max_pages} trang)`
    }
    case 'discover': {
      const c = config as NodeConfigMap['discover']
      return `độ sâu ${c.max_depth}, ≤ ${c.max_pages} trang${c.same_domain ? ', cùng domain' : ''}`
    }
    case 'extract': {
      const c = config as NodeConfigMap['extract']
      const scope = c.item_selector ? `mỗi "${c.item_selector}"` : c.item_path ? `mỗi ${c.item_path}` : 'mỗi trang'
      return `${c.fields.length} field · ${scope}`
    }
    case 'llm_extract': {
      const c = config as NodeConfigMap['llm_extract']
      return `${c.fields.length} field${c.multiple ? ' · nhiều bản ghi' : ''}`
    }
    case 'follow': {
      const c = config as NodeConfigMap['follow']
      if (c.url_field) return `field: ${c.url_field}`
      if (c.url_template) return `template: ${c.url_template}`
      return `link: ${c.link_selector ?? ''}`
    }
    case 'filter': {
      const c = config as NodeConfigMap['filter']
      return `${c.conditions.length} điều kiện (${c.match === 'all' ? 'tất cả' : 'bất kỳ'})`
    }
    case 'transform':
      return `${(config as NodeConfigMap['transform']).operations.length} thao tác`
    case 'dedupe':
      return `khoá: ${(config as NodeConfigMap['dedupe']).keys.join(', ')}`
    case 'split': {
      const c = config as NodeConfigMap['split']
      return `tách ${c.field}${c.separator ? ` theo "${c.separator}"` : ''}`
    }
    case 'save': {
      const c = config as NodeConfigMap['save']
      return `→ ${c.table_name} · ${c.schema_mode}${c.columns.length ? ` · ${c.columns.length} cột` : ''}`
    }
    case 'webhook_out':
      return `→ ${(config as NodeConfigMap['webhook_out']).url}`
  }
}
