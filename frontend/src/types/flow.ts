// Mirrors app/flow/schema.py — keep in sync.

export type NodeType = 'start' | 'fetch' | 'paginate' | 'extract' | 'llm_extract' | 'follow' | 'save'

export interface Position {
  x: number
  y: number
}

export type BrowserActionType = 'click' | 'type' | 'scroll' | 'wait' | 'wait_for'

export interface BrowserAction {
  type: BrowserActionType
  selector: string | null
  value: string | null
  times: number
  ms: number
}

export type TransformType =
  | 'trim'
  | 'lower'
  | 'upper'
  | 'number'
  | 'regex'
  | 'replace'
  | 'absolute_url'
  | 'join'
  | 'first'
  | 'default'

export interface Transform {
  type: TransformType
  pattern: string | null
  replacement: string
  group: number
  separator: string
  value: string | null
}

export type FieldKind = 'css' | 'xpath' | 'regex' | 'emails' | 'phones' | 'json'

export interface FieldRule {
  name: string
  kind: FieldKind
  selector: string
  attr: string | null
  multiple: boolean
  required: boolean
  transforms: Transform[]
}

export interface StartConfig {
  urls: string[]
  url_pattern: string | null
  ids: string[]
}

export type RenderMode = 'auto' | 'static' | 'browser'

export interface FetchConfig {
  render: RenderMode
  wait_for: string | null
  wait_after_ms: number
  timeout_s: number
  actions: BrowserAction[]
  respect_robots: boolean
  use_proxy: boolean
  // browser only: capture JSON responses whose URL contains this substring
  capture_json_url_contains: string | null
}

export type PaginateMode = 'next_selector' | 'url_template'

export interface PaginateConfig {
  mode: PaginateMode
  next_selector: string | null
  url_template: string | null
  start_page: number
  max_pages: number
}

export interface ExtractConfig {
  item_selector: string | null
  // JSON path when the page payload is JSON, e.g. data.items[*]
  item_path: string | null
  fields: FieldRule[]
}

export interface LlmField {
  name: string
  description: string
}

export interface LlmExtractConfig {
  instructions: string
  fields: LlmField[]
  multiple: boolean
  max_chars: number
}

export interface FollowConfig {
  url_field: string | null
  link_selector: string | null
  max_links: number | null
}

export interface SaveConfig {
  table_name: string
  unique_key: string
}

export interface NodeConfigMap {
  start: StartConfig
  fetch: FetchConfig
  paginate: PaginateConfig
  extract: ExtractConfig
  llm_extract: LlmExtractConfig
  follow: FollowConfig
  save: SaveConfig
}

interface NodeDefBase<T extends NodeType> {
  id: string
  type: T
  label: string | null
  position: Position
  config: NodeConfigMap[T]
}

export type FlowNodeDef = { [T in NodeType]: NodeDefBase<T> }[NodeType]

export interface FlowEdgeDef {
  id: string | null
  source: string
  target: string
}

export interface CookieDef {
  name: string
  value: string
  domain: string
  path: string
}

export interface SessionConfig {
  login_url: string | null
  actions: BrowserAction[]
  success_selector: string | null
  cookies: CookieDef[]
  headers: Record<string, string>
}

export type NotifyEvent = 'failed' | 'completed' | 'no_records'

export const NOTIFY_EVENTS: readonly NotifyEvent[] = ['failed', 'completed', 'no_records']

export interface NotifyConfig {
  webhook_url: string
  on: NotifyEvent[]
}

export interface FlowSettings {
  max_concurrent: number
  max_items: number | null
  delay_ms: number
  session: SessionConfig | null
  notify: NotifyConfig | null
}

export interface FlowDefinition {
  nodes: FlowNodeDef[]
  edges: FlowEdgeDef[]
  settings: FlowSettings
}

export const ALLOWED_EDGES: Record<NodeType, readonly NodeType[]> = {
  start: ['fetch'],
  fetch: ['paginate', 'extract', 'llm_extract', 'follow'],
  paginate: ['extract', 'llm_extract', 'follow'],
  extract: ['follow', 'save'],
  llm_extract: ['follow', 'save'],
  follow: ['fetch'],
  save: [],
}

export const NODE_TYPES: readonly NodeType[] = [
  'start',
  'fetch',
  'paginate',
  'extract',
  'llm_extract',
  'follow',
  'save',
]

// ------------------------------------------------------------------ API shapes

export interface FlowSummary {
  id: number
  name: string
  description: string | null
  updated_at: string
  schedule: string | null
  schedule_enabled: boolean
}

export interface FlowRecord extends FlowSummary {
  definition: FlowDefinition
  created_at: string
}

export interface FlowUpsert {
  name: string
  description: string | null
  definition: FlowDefinition
  schedule: string | null
  schedule_enabled: boolean
}

export interface FlowMeta {
  schedule_timezone: string
  llm_enabled: boolean
  secrets: string[]
}

export interface NotifyTestResult {
  ok: boolean
  status_code: number | null
  error: string | null
}

export interface PreviewLimits {
  max_start_urls: number
  max_pages: number
  max_follow: number
  max_records: number
}

export type JsonValue = string | number | boolean | null | JsonValue[] | { [key: string]: JsonValue }
export type CellValue = JsonValue
export type DataRow = Record<string, CellValue>

export interface NodeStat {
  in: number
  out: number
  errors: number
}

export interface PreviewError {
  node_id: string
  url: string | null
  error: string
}

export interface PreviewResult {
  records: DataRow[]
  node_stats: Record<string, NodeStat>
  logs: string[]
  errors: PreviewError[]
}

export interface RenderResult {
  html: string
  final_url: string
}

export interface ExecutionSummary {
  id: string
  status: string
  started_at: string | null
  completed_at: string | null
  error: string | null
}

export interface ExecutionLogEntry {
  message?: string
  timestamp?: string
  level?: string
}

export type ExecutionLog = string | ExecutionLogEntry

export interface ExecutionStatus {
  status: string
  logs?: ExecutionLog[]
  error?: string | null
}
