import type {
  BrowserAction,
  ExecutionStatus,
  ExecutionSummary,
  ExportFormat,
  FlowDefinition,
  FlowMeta,
  FlowRecord,
  FlowSummary,
  FlowTemplate,
  FlowUpsert,
  LlmConnection,
  LlmConnectionBody,
  LlmModelsResult,
  LlmProvider,
  LlmTestBody,
  NotifyTestResult,
  PreviewLimits,
  PreviewResult,
  RenderResult,
  TableColumn,
  TableRows,
  UsageReport,
  ValidationIssue,
} from '../types/flow'

const API_BASE = import.meta.env.VITE_API_BASE ?? '/api'
export const API_KEY_STORAGE = 'pcrawler_api_key'

interface ErrorBody {
  detail?: string | ValidationIssue[]
}

export class ApiError extends Error {
  readonly status: number
  readonly issues: ValidationIssue[]

  constructor(status: number, message: string, issues: ValidationIssue[] = []) {
    super(message)
    this.status = status
    this.issues = issues
  }
}

export function formatIssue(issue: ValidationIssue): string {
  const path = issue.loc.filter((p) => p !== 'body').join('.')
  return path ? `${path}: ${issue.msg}` : issue.msg
}

function authHeaders(): Record<string, string> {
  const apiKey = localStorage.getItem(API_KEY_STORAGE)
  return apiKey ? { 'X-API-Key': apiKey } : {}
}

async function toError(res: Response): Promise<ApiError> {
  let parsed: ErrorBody | null = null
  try {
    parsed = (await res.json()) as ErrorBody
  } catch {
    parsed = null
  }
  const fallback = `${res.status} ${res.statusText}`
  if (!parsed || parsed.detail === undefined) return new ApiError(res.status, fallback)
  if (typeof parsed.detail === 'string') return new ApiError(res.status, parsed.detail)
  return new ApiError(res.status, parsed.detail.map(formatIssue).join('\n'), parsed.detail)
}

async function request<T>(method: string, path: string, body?: object): Promise<T> {
  const headers = authHeaders()
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  const res = await fetch(`${API_BASE}${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  })
  if (!res.ok) throw await toError(res)
  return (await res.json()) as T
}

function filenameFrom(res: Response, fallback: string): string {
  const disposition = res.headers.get('Content-Disposition') ?? ''
  const star = /filename\*=UTF-8''([^;]+)/i.exec(disposition)
  if (star) return decodeURIComponent(star[1])
  const plain = /filename="?([^";]+)"?/i.exec(disposition)
  return plain ? plain[1] : fallback
}

/** Fetch with auth header and save as a file (anchor download needs the header too). */
async function download(path: string, fallbackName: string): Promise<string> {
  const res = await fetch(`${API_BASE}${path}`, { headers: authHeaders() })
  if (!res.ok) throw await toError(res)
  const blob = await res.blob()
  const name = filenameFrom(res, fallbackName)
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = name
  document.body.appendChild(a)
  a.click()
  a.remove()
  window.setTimeout(() => URL.revokeObjectURL(url), 1000)
  return name
}

function query(params: Record<string, string | number | null | undefined>): string {
  const q = new URLSearchParams()
  for (const [k, v] of Object.entries(params)) {
    if (v !== null && v !== undefined && v !== '') q.set(k, String(v))
  }
  const s = q.toString()
  return s ? `?${s}` : ''
}

const table = (name: string) => `/data/tables/${encodeURIComponent(name)}`

export const api = {
  meta: () => request<FlowMeta>('GET', '/flows/meta'),
  templates: () => request<FlowTemplate[]>('GET', '/flows/templates'),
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
    request<RenderResult>('POST', '/flows/render', { url, render, wait_after_ms: waitAfterMs, actions }),
  notifyTest: (target: { webhook_url: string } | { email_to: string }) =>
    request<NotifyTestResult>('POST', '/flows/notify-test', target),
  runFlow: (id: number) => request<{ execution_id: string; status: string }>('POST', `/flows/${id}/run`),
  listExecutions: (id: number) => request<ExecutionSummary[]>('GET', `/flows/${id}/executions`),
  executionStatus: (executionId: string) => request<ExecutionStatus>('GET', `/crawl/status/${executionId}`),

  listTables: () => request<string[]>('GET', '/data/tables'),
  tableSchema: (name: string) => request<TableColumn[]>('GET', `${table(name)}/schema`),
  tableRows: (
    name: string,
    opts: { limit: number; offset: number; executionId?: string | null; q?: string | null },
  ) =>
    request<TableRows>(
      'GET',
      `${table(name)}/rows${query({ limit: opts.limit, offset: opts.offset, execution_id: opts.executionId, q: opts.q })}`,
    ),
  exportTable: (name: string, format: ExportFormat, executionId?: string | null) =>
    download(`${table(name)}/export${query({ format, execution_id: executionId })}`, `${name}.${format}`),

  llmProviders: () => request<LlmProvider[]>('GET', '/llm/providers'),
  llmConnections: () => request<LlmConnection[]>('GET', '/llm/connections'),
  createLlmConnection: (body: LlmConnectionBody) => request<LlmConnection>('POST', '/llm/connections', body),
  updateLlmConnection: (id: number, body: LlmConnectionBody) =>
    request<LlmConnection>('PUT', `/llm/connections/${id}`, body),
  deleteLlmConnection: (id: number) => request<{ ok: boolean }>('DELETE', `/llm/connections/${id}`),
  testLlm: (body: LlmTestBody) => request<LlmModelsResult>('POST', '/llm/test', body),
  llmModels: (id: number) => request<LlmModelsResult>('GET', `/llm/connections/${id}/models`),
  llmUsage: (opts: { days: number; flowId?: number | null; executionId?: string | null }) =>
    request<UsageReport>(
      'GET',
      `/llm/usage${query({ days: opts.days, flow_id: opts.flowId, execution_id: opts.executionId })}`,
    ),
}

export type Result<T> = { ok: true; value: T } | { ok: false; error: string; issues: ValidationIssue[] }

// Promise rejections are untyped; normalize them to a message once here.
export function attempt<T>(promise: Promise<T>): Promise<Result<T>> {
  return promise.then(
    (value): Result<T> => ({ ok: true, value }),
    (err: Error): Result<T> => ({
      ok: false,
      error: err instanceof Error ? err.message : String(err),
      issues: err instanceof ApiError ? err.issues : [],
    }),
  )
}
