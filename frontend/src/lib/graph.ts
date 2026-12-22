import type { Edge, Node } from '@xyflow/react'
import type {
  FlowDefinition,
  FlowNodeDef,
  FlowSettings,
  NodeConfigMap,
  NodeStat,
  NodeType,
} from '../types/flow'
import { ALLOWED_EDGES } from '../types/flow'

// React Flow node data must be a `type` (index-signature compatible), not an interface.
export type FlowNodeData<T extends NodeType> = {
  config: NodeConfigMap[T]
  label: string | null
  stats: NodeStat | null
}

export type AppNode = { [T in NodeType]: Node<FlowNodeData<T>, T> }[NodeType]

export function toCanvas(def: FlowDefinition): { nodes: AppNode[]; edges: Edge[] } {
  const nodes = def.nodes.map(
    (n) =>
      ({
        id: n.id,
        type: n.type,
        position: n.position,
        data: { config: n.config, label: n.label, stats: null },
      }) as AppNode,
  )
  const edges: Edge[] = def.edges.map((e) => ({
    id: e.id ?? `e_${e.source}_${e.target}`,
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

export function nextNodeId(nodes: AppNode[], type: NodeType): string {
  let i = 1
  const ids = new Set(nodes.map((n) => n.id))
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

export function summarize(type: NodeType, config: NodeConfigMap[NodeType]): string {
  switch (type) {
    case 'start': {
      const c = config as NodeConfigMap['start']
      return c.url_pattern ? `${c.url_pattern} × ${c.ids.length} id` : `${c.urls.length} URL`
    }
    case 'fetch': {
      const c = config as NodeConfigMap['fetch']
      const actions = c.actions.length ? `, ${c.actions.length} action` : ''
      return `render: ${c.render}${actions}`
    }
    case 'paginate': {
      const c = config as NodeConfigMap['paginate']
      const how = c.mode === 'next_selector' ? c.next_selector : c.url_template
      return `${how ?? ''} (≤ ${c.max_pages} trang)`
    }
    case 'extract': {
      const c = config as NodeConfigMap['extract']
      const scope = c.item_selector ? `mỗi "${c.item_selector}"` : 'mỗi trang'
      return `${c.fields.length} field, ${scope}`
    }
    case 'llm_extract': {
      const c = config as NodeConfigMap['llm_extract']
      return `${c.fields.length} field${c.multiple ? ', nhiều bản ghi' : ''}`
    }
    case 'follow': {
      const c = config as NodeConfigMap['follow']
      return c.url_field ? `field: ${c.url_field}` : `link: ${c.link_selector ?? ''}`
    }
    case 'save':
      return `→ ${(config as NodeConfigMap['save']).table_name}`
  }
}
