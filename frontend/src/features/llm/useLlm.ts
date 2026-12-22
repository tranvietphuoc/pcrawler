import { useCallback, useEffect, useState } from 'react'
import { api, attempt } from '../../api/client'
import type { LlmConnection, LlmModelsResult, LlmProvider } from '../../types/flow'

// Module-level caches: shared by settings and every llm_extract form in a session
let providersCache: LlmProvider[] | null = null
let connectionsCache: LlmConnection[] | null = null
const modelsCache = new Map<number, LlmModelsResult>()
const listeners = new Set<() => void>()

function notify() {
  listeners.forEach((fn) => fn())
}

export async function refreshConnections(): Promise<string | null> {
  const res = await attempt(api.llmConnections())
  if (!res.ok) return res.error
  connectionsCache = res.value
  notify()
  return null
}

export function forgetModels(connectionId: number) {
  modelsCache.delete(connectionId)
}

export function useLlmProviders(): LlmProvider[] | null {
  const [providers, setProviders] = useState<LlmProvider[] | null>(providersCache)
  useEffect(() => {
    if (providersCache) return
    void attempt(api.llmProviders()).then((res) => {
      if (!res.ok) return
      providersCache = res.value
      setProviders(res.value)
    })
  }, [])
  return providers
}

export function useLlmConnections(): { connections: LlmConnection[] | null; error: string | null; reload: () => Promise<void> } {
  const [connections, setConnections] = useState<LlmConnection[] | null>(connectionsCache)
  const [error, setError] = useState<string | null>(null)
  const reload = useCallback(async () => {
    setError(await refreshConnections())
  }, [])
  useEffect(() => {
    const sync = () => setConnections(connectionsCache)
    listeners.add(sync)
    if (connectionsCache === null) void refreshConnections().then(setError)
    return () => {
      listeners.delete(sync)
    }
  }, [])
  return { connections, error, reload }
}

/** Models of a saved connection, fetched once per session (null id = nothing to load). */
export function useConnectionModels(connectionId: number | null): { result: LlmModelsResult | null; loading: boolean; reload: () => void } {
  const [fetched, setFetched] = useState<{ id: number; value: LlmModelsResult } | null>(null)
  const [loading, setLoading] = useState(false)
  const [tick, setTick] = useState(0)

  useEffect(() => {
    if (connectionId === null) return
    if (modelsCache.has(connectionId) && tick === 0) return
    let alive = true
    setLoading(true)
    void attempt(api.llmModels(connectionId)).then((res) => {
      if (!alive) return
      const value: LlmModelsResult = res.ok ? res.value : { ok: false, models: [], error: res.error }
      if (value.ok) modelsCache.set(connectionId, value)
      setFetched({ id: connectionId, value })
      setLoading(false)
    })
    return () => {
      alive = false
    }
  }, [connectionId, tick])

  // Cache hit is read during render; a fetch result only applies to its own connection
  const result =
    connectionId === null
      ? null
      : (modelsCache.get(connectionId) ?? (fetched && fetched.id === connectionId ? fetched.value : null))
  return {
    result,
    loading,
    reload: () => {
      if (connectionId !== null) modelsCache.delete(connectionId)
      setTick((t) => t + 1)
    },
  }
}

export function providerLabel(providers: LlmProvider[] | null, key: string): string {
  return providers?.find((p) => p.key === key)?.label ?? key
}
