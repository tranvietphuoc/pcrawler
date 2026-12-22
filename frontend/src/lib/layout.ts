import { Graph, layout } from '@dagrejs/dagre'
import type { Edge } from '@xyflow/react'
import type { AppNode } from './graph'

const NODE_WIDTH = 240
const NODE_HEIGHT = 96

/** Top-to-bottom layered layout; returns nodes with new positions. */
export function autoLayout(nodes: AppNode[], edges: Edge[]): AppNode[] {
  const g = new Graph()
  g.setGraph({ rankdir: 'TB', nodesep: 60, ranksep: 70 })
  g.setDefaultEdgeLabel(() => ({}))
  for (const n of nodes) {
    g.setNode(n.id, { width: n.measured?.width ?? NODE_WIDTH, height: n.measured?.height ?? NODE_HEIGHT })
  }
  for (const e of edges) g.setEdge(e.source, e.target)
  layout(g)
  return nodes.map((n) => {
    const pos = g.node(n.id)
    const width = n.measured?.width ?? NODE_WIDTH
    const height = n.measured?.height ?? NODE_HEIGHT
    // dagre returns centers; React Flow positions are top-left corners
    return { ...n, position: { x: pos.x - width / 2, y: pos.y - height / 2 } }
  })
}
