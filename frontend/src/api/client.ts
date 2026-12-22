import type {
  DataRow,
  ExecutionStatus,
  ExecutionSummary,
  FlowDefinition,
  FlowRecord,
  FlowSummary,
  FlowMeta,
  NotifyTestResult,
  FlowUpsert,
  PreviewLimits,
  PreviewResult,
  RenderResult,
  BrowserAction,
} from '../types/flow'

const API_BASE = import.meta.env.VITE_API_BASE ?? '/api'
export const API_KEY_STORAGE = 'pcrawler_api_key'

interface ValidationIssue {
  loc: Array<string | number>
  msg: string
}

interface ErrorBody {
  detail?: string | ValidationIssue[]
}

export class ApiError extends Error {
  readonly status: number

  constructor(status: number, message: string) {
    super(message)
    this.status = status
  }
}

function formatDetail(body: ErrorBody | null, fallback: string): string {
  if (!body || body.detail === undefined) return fallback
  if (typeof body.detail === 'string') return body.detail
  return body.detail
    .map((issue) => {
      const path = issue.loc.filter((p) => p !== 'body').join('.')
      return path ? `${path}: ${issue.msg}` : issue.msg
    })
    .join('\n')
}

async function request<T>(method: string, path: string, body?: object): Promise<T> {
  const headers: Record<string, string> = {}
  const apiKey = localStorage.getItem(API_KEY_STORAGE)
  if (apiKey) headers['X-API-Key'] = apiKey
  if (body !== undefined) headers['Content-Type'] = 'application/json'

  const res = await fetch(`${API_BASE}${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  })

  if (!res.ok) {
    let parsed: ErrorBody | null = null
    try {
      parsed = (await res.json()) as ErrorBody
    } catch {
      parsed = null
    }
    throw new ApiError(res.status, formatDetail(parsed, `${res.status} ${res.statusText}`))
  }
  return (await res.json()) as T
}

export const api = {
  meta: () => request<FlowMeta>('GET', '/flows/meta'),
  listFlows: () => request<FlowSummary[]>('GET', '/flows'),
  getFlow: (id: number) => request<FlowRecord>('GET', `/flows/${id}`),
  createFlow: (body: FlowUpsert) => request<FlowRecord>('POST', '/flows', body),
  updateFlow: (id: number, body: FlowUpsert) => request<FlowRecord>('PUT', `/flows/${id}`, body),
  deleteFlow: (id: number) => request<{ ok: boolean }>('DELETE', `/flows/${id}`),
  validate: (definition: FlowDefinition) =>
    request<{ ok: boolean }>('POST', '/flows/validate', { definition }),
  preview: (definition: FlowDefinition, limits?: PreviewLimits) =>
    request<PreviewResult>('POST', '/flows/preview', { definition, limits }),
  render: (url: string, render: 'static' | 'browser', waitAfterMs: number, actions: BrowserAction[]) =>
    request<RenderResult>('POST', '/flows/render', {
      url,
      render,
      wait_after_ms: waitAfterMs,
      actions,
    }),
  notifyTest: (webhookUrl: string) =>
    request<NotifyTestResult>('POST', '/flows/notify-test', { webhook_url: webhookUrl }),
  runFlow: (id: number) =>
    request<{ execution_id: string; status: string }>('POST', `/flows/${id}/run`),
  listExecutions: (id: number) => request<ExecutionSummary[]>('GET', `/flows/${id}/executions`),
  executionStatus: (executionId: string) =>
    request<ExecutionStatus>('GET', `/crawl/status/${executionId}`),
  tableData: (table: string, limit: number, offset: number) =>
    request<DataRow[]>(
      'GET',
      `/data/tables/${encodeURIComponent(table)}/data?limit=${limit}&offset=${offset}`,
    ),
}


export type Result<T> = { ok: true; value: T } | { ok: false; error: string }

// Promise rejections are untyped; normalize them to a message once here.
export function attempt<T>(promise: Promise<T>): Promise<Result<T>> {
  return promise.then(
    (value): Result<T> => ({ ok: true, value }),
    (err: Error): Result<T> => ({ ok: false, error: err instanceof Error ? err.message : String(err) }),
  )
}
