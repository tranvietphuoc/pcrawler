import { useCallback, useEffect, useRef, useState } from 'react'
import type { Edge } from '@xyflow/react'
import type { AppNode } from '../../lib/graph'

interface Snapshot {
  nodes: AppNode[]
  edges: Edge[]
}

const LIMIT = 100
const SETTLE_MS = 350

/** Structural fingerprint: ignores selection, measurement and preview stats. */
export function fingerprint(nodes: AppNode[], edges: Edge[]): string {
  return JSON.stringify({
    n: nodes.map((n) => [n.id, n.type, Math.round(n.position.x), Math.round(n.position.y), n.data.config, n.data.label]),
    e: edges.map((e) => [e.source, e.target]),
  })
}

/**
 * Snapshot undo/redo. Changes are recorded once the graph settles (so a drag or
 * a burst of typing becomes one step).
 */
export function useHistory(nodes: AppNode[], edges: Edge[], apply: (s: Snapshot) => void, ready: boolean) {
  const past = useRef<Snapshot[]>([])
  const future = useRef<Snapshot[]>([])
  const current = useRef<{ snap: Snapshot; fp: string } | null>(null)
  const restoring = useRef(false)
  const [counts, setCounts] = useState({ past: 0, future: 0 })
  const sync = () => setCounts({ past: past.current.length, future: future.current.length })

  useEffect(() => {
    if (!ready) return
    const fp = fingerprint(nodes, edges)
    if (current.current === null) {
      current.current = { snap: { nodes, edges }, fp }
      return
    }
    if (fp === current.current.fp) return
    if (restoring.current) {
      restoring.current = false
      current.current = { snap: { nodes, edges }, fp }
      return
    }
    const timer = window.setTimeout(() => {
      if (current.current) past.current = [...past.current.slice(-LIMIT + 1), current.current.snap]
      future.current = []
      current.current = { snap: { nodes, edges }, fp }
      sync()
    }, SETTLE_MS)
    return () => window.clearTimeout(timer)
  }, [nodes, edges, ready])

  const strip = (s: Snapshot): Snapshot => ({
    nodes: s.nodes.map((n) => ({ ...n, selected: false })),
    edges: s.edges,
  })

  const undo = useCallback(() => {
    const prev = past.current.pop()
    if (!prev || !current.current) return
    future.current.push(current.current.snap)
    restoring.current = true
    apply(strip(prev))
    sync()
  }, [apply])

  const redo = useCallback(() => {
    const next = future.current.pop()
    if (!next || !current.current) return
    past.current.push(current.current.snap)
    restoring.current = true
    apply(strip(next))
    sync()
  }, [apply])

  return { undo, redo, canUndo: counts.past > 0, canRedo: counts.future > 0 }
}
