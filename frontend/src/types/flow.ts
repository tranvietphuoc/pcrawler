// Mirrors app/flow/schema.py — keep in sync.

export type NodeType =
  | 'start'
  | 'fetch'
  | 'paginate'
  | 'discover'
  | 'extract'
  | 'llm_extract'
  | 'follow'
  | 'filter'
  | 'transform'
  | 'dedupe'
  | 'split'
  | 'save'
  | 'webhook_out'

export const IDENTIFIER_RE = /^[A-Za-z_][A-Za-z0-9_]{0,62}$/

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

// ----------------------------------------------------------------- node configs

export interface StartConfig {
  urls: string[]
  url_pattern: string | null
  ids: string[]
  sitemap_url: string | null
  sitemap_filter: string | null
  from_table: string | null
  from_column: string | null
  max_urls: number | null
}

export type RenderMode = 'auto' | 'static' | 'browser'
export type HttpMethod = 'GET' | 'POST'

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
  method: HttpMethod
  headers: Record<string, string>
  body: string | null
  retries: number
}

export type PaginateMode = 'next_selector' | 'url_template'

export interface PaginateConfig {
  mode: PaginateMode
  next_selector: string | null
  url_template: string | null
  start_page: number
  max_pages: number
}

export interface DiscoverConfig {
  link_selector: string
  same_domain: boolean
  include_pattern: string | null
  exclude_pattern: string | null
  max_depth: number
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

export type LlmEffort = 'low' | 'medium' | 'high' | 'xhigh' | 'max'
export const LLM_EFFORTS: readonly LlmEffort[] = ['low', 'medium', 'high', 'xhigh', 'max']

export interface LlmExtractConfig {
  instructions: string
  fields: LlmField[]
  multiple: boolean
  max_chars: number
  /** null = default connection */
  connection_id: number | null
  /** null = the connection's default model */
  model: string | null
  max_output_tokens: number
  /** Ignored by Claude (Anthropic) */
  temperature: number | null
  /** Claude only */
  effort: LlmEffort | null
}

export interface FollowConfig {
  url_field: string | null
  url_template: string | null
  link_selector: string | null
  max_links: number | null
}

export type ConditionOp =
  | 'exists'
  | 'not_exists'
  | 'equals'
  | 'not_equals'
  | 'contains'
  | 'not_contains'
  | 'regex'
  | 'gt'
  | 'gte'
  | 'lt'
  | 'lte'

export const CONDITION_OPS: readonly ConditionOp[] = [
  'exists',
  'not_exists',
  'equals',
  'not_equals',
  'contains',
  'not_contains',
  'regex',
  'gt',
  'gte',
  'lt',
  'lte',
]

export interface Condition {
  field: string
  op: ConditionOp
  value: string | null
}

export interface FilterConfig {
  conditions: Condition[]
  match: 'all' | 'any'
}

export type TransformOpType = 'set' | 'rename' | 'delete' | 'apply'

export interface TransformOp {
  op: TransformOpType
  field: string
  to: string | null
  template: string | null
  transforms: Transform[]
}

export interface TransformConfig {
  operations: TransformOp[]
}

export interface DedupeConfig {
  keys: string[]
}

export interface SplitConfig {
  field: string
  separator: string | null
  as_field: string | null
}

export type ColumnType = 'text' | 'integer' | 'float' | 'boolean' | 'datetime' | 'json'
export const COLUMN_TYPES: readonly ColumnType[] = ['text', 'integer', 'float', 'boolean', 'datetime', 'json']

export interface ColumnDef {
  name: string
  type: ColumnType
  required: boolean
  index: boolean
}

export type SchemaMode = 'auto' | 'strict' | 'hybrid'

export interface SaveConfig {
  table_name: string
  unique_key: string
  schema_mode: SchemaMode
  columns: ColumnDef[]
  add_metadata: boolean
}

export interface WebhookOutConfig {
  url: string
  headers: Record<string, string>
  batch_size: number
}

export interface NodeConfigMap {
  start: StartConfig
  fetch: FetchConfig
  paginate: PaginateConfig
  discover: DiscoverConfig
  extract: ExtractConfig
  llm_extract: LlmExtractConfig
  follow: FollowConfig
  filter: FilterConfig
  transform: TransformConfig
  dedupe: DedupeConfig
  split: SplitConfig
  save: SaveConfig
  webhook_out: WebhookOutConfig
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
  webhook_url: string | null
  email_to: string[]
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

// Mirrors the groups in schema.py
const PAGE_PROCESSORS: readonly NodeType[] = ['paginate', 'discover']
const EXTRACTORS: readonly NodeType[] = ['extract', 'llm_extract']
const RECORD_PROCESSORS: readonly NodeType[] = ['filter', 'transform', 'dedupe', 'split']
const SINKS: readonly NodeType[] = ['save', 'webhook_out']
const RECORD_NEXT: readonly NodeType[] = [...RECORD_PROCESSORS, ...SINKS, 'follow']

export const ALLOWED_EDGES: Record<NodeType, readonly NodeType[]> = {
  start: ['fetch'],
  fetch: [...PAGE_PROCESSORS, ...EXTRACTORS, 'follow'],
  paginate: [...EXTRACTORS, 'follow', 'discover'],
  discover: [...EXTRACTORS, 'follow', 'paginate'],
  extract: RECORD_NEXT,
  llm_extract: RECORD_NEXT,
  filter: RECORD_NEXT,
  transform: RECORD_NEXT,
  dedupe: RECORD_NEXT,
  split: RECORD_NEXT,
  follow: ['fetch'],
  save: [],
  webhook_out: [],
}

export const NODE_TYPES: readonly NodeType[] = [
  'start',
  'fetch',
  'paginate',
  'discover',
  'follow',
  'extract',
  'llm_extract',
  'filter',
  'transform',
  'dedupe',
  'split',
  'save',
  'webhook_out',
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

export interface FlowTemplate {
  key: string
  name: string
  description: string | null
  definition: FlowDefinition
}

export interface FlowMeta {
  schedule_timezone: string
  llm_enabled: boolean
  secrets: string[]
  email_enabled: boolean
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
  llm_usage?: LlmUsageEntry[]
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
  llm_tokens?: number
  llm_cost_usd?: number | null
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

export interface TableColumn {
  name: string
  type: string
}

export interface TableRows {
  columns: string[]
  rows: DataRow[]
  total: number
}

export interface ValidationIssue {
  loc: Array<string | number>
  msg: string
}

export type ExportFormat = 'csv' | 'xlsx'

// ------------------------------------------------------------------- LLM

export type LlmAdapter = 'openai_compatible' | 'anthropic'

export interface LlmProvider {
  key: string
  label: string
  adapter: LlmAdapter
  default_base_url: string | null
  needs_api_key: boolean
  json_mode: boolean
  /** Provider returns the billed cost in each response (OpenRouter, xAI) */
  reports_cost: boolean
}

export interface LlmConnection {
  id: number
  name: string
  provider: string
  base_url: string | null
  has_api_key: boolean
  api_key_hint: string | null
  default_model: string | null
  reports_cost: boolean
  is_default: boolean
  updated_at: string | null
}

export interface LlmConnectionBody {
  name: string
  provider: string
  base_url: string | null
  /** null = keep stored key, "" = remove, value = replace */
  api_key: string | null
  default_model: string | null
  is_default: boolean
}

export interface LlmTestBody {
  provider: string
  base_url: string | null
  api_key: string | null
  connection_id: number | null
}

export interface LlmModelsResult {
  ok: boolean
  models: string[]
  error: string | null
}

export interface LlmUsageEntry {
  connection_id: number | null
  provider: string
  model: string
  calls: number
  errors: number
  input_tokens: number
  output_tokens: number
  cache_read_tokens: number
  cache_write_tokens: number
  cost_usd: number | null
}

export interface UsageTotals {
  calls: number
  input_tokens: number
  output_tokens: number
  /** Sum of provider-reported cost; rows without a reported cost are excluded */
  cost_usd: number
  rows_without_cost: number
}

export interface UsageByModel extends UsageTotals {
  provider: string
  model: string
}

export interface UsageByDay extends UsageTotals {
  day: string
}

export interface UsageReport {
  days: number
  totals: UsageTotals
  by_model: UsageByModel[]
  by_day: UsageByDay[]
}
