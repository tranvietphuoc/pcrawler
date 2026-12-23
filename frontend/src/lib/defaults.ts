import {
  ArrowRightLeft,
  Brain,
  CopyMinus,
  Database,
  Download,
  Filter,

  Layers,
  Link2,
  ListTree,
  Play,
  Scissors,
  Send,
  Wand2,
  type LucideIcon,
} from 'lucide-react'
import type {
  BrowserAction,
  ColumnDef,
  Condition,
  FieldRule,
  FlowDefinition,
  FlowSettings,
  NodeConfigMap,
  NodeType,
  NotifyConfig,
  PreviewLimits,
  SessionConfig,
  Transform,
  TransformOp,
} from '../types/flow'

export function defaultConfig<T extends NodeType>(type: T): NodeConfigMap[T] {
  const configs: NodeConfigMap = {
    start: {
      urls: ['https://example.com'],
      url_pattern: null,
      ids: [],
      sitemap_url: null,
      sitemap_filter: null,
      from_table: null,
      from_column: null,
      max_urls: null,
    },
    fetch: {
      render: 'auto',
      wait_for: null,
      wait_after_ms: 0,
      timeout_s: 60,
      actions: [],
      respect_robots: true,
      use_proxy: false,
      capture_json_url_contains: null,
      method: 'GET',
      headers: {},
      body: null,
      retries: 2,
    },
    paginate: {
      mode: 'next_selector',
      next_selector: 'a.next',
      url_template: null,
      start_page: 2,
      max_pages: 5,
    },
    discover: {
      link_selector: 'a[href]',
      same_domain: true,
      include_pattern: null,
      exclude_pattern: null,
      max_depth: 2,
      max_pages: 100,
    },
    extract: { item_selector: null, item_path: null, fields: [defaultField('title')] },
    llm_extract: {
      instructions: '',
      fields: [{ name: 'title', description: 'Tiêu đề chính của trang' }],
      multiple: false,
      max_chars: 20000,
      connection_id: null,
      model: null,
      max_output_tokens: 16000,
      temperature: null,
      effort: null,
    },
    follow: { url_field: 'url', url_template: null, link_selector: null, max_links: null },
    filter: { conditions: [defaultCondition()], match: 'all' },
    transform: { operations: [defaultTransformOp()] },
    dedupe: { keys: ['source_url'] },
    split: { field: 'items', separator: null, as_field: null },
    save: {
      table_name: 'crawled_data',
      unique_key: 'source_url',
      schema_mode: 'auto',
      columns: [],
      add_metadata: true,
    },
    webhook_out: { url: 'https://', headers: {}, batch_size: 50 },
  }
  return structuredClone(configs[type])
}

export function defaultField(name: string): FieldRule {
  return { name, kind: 'css', selector: 'h1', attr: null, multiple: false, required: false, transforms: [] }
}

export function defaultTransform(): Transform {
  return { type: 'trim', pattern: null, replacement: '', group: 0, separator: ', ', value: null }
}

export function defaultAction(): BrowserAction {
  return { type: 'click', selector: '', value: null, times: 1, ms: 1000 }
}

export function defaultCondition(): Condition {
  return { field: 'title', op: 'exists', value: null }
}

export function defaultTransformOp(): TransformOp {
  return { op: 'set', field: 'source', to: null, template: 'crawler', transforms: [] }
}

export function defaultColumn(name: string): ColumnDef {
  return { name, type: 'text', required: false, index: false }
}

export const DEFAULT_SETTINGS: FlowSettings = {
  max_concurrent: 5,
  max_items: null,
  delay_ms: 0,
  session: null,
  notify: null,
}

export const DEFAULT_PREVIEW_LIMITS: PreviewLimits = {
  max_start_urls: 1,
  max_pages: 1,
  max_follow: 3,
  max_records: 20,
}

export function defaultSession(): SessionConfig {
  return { login_url: null, actions: [], success_selector: null, cookies: [], headers: {} }
}

export function defaultNotify(): NotifyConfig {
  return { webhook_url: null, email_to: [], on: ['failed', 'no_records'] }
}

export function emptyDefinition(): FlowDefinition {
  return {
    nodes: [
      { id: 'start_1', type: 'start', label: null, position: { x: 0, y: 0 }, config: defaultConfig('start') },
      { id: 'fetch_1', type: 'fetch', label: null, position: { x: 0, y: 140 }, config: defaultConfig('fetch') },
    ],
    edges: [{ id: 'e_start_1_fetch_1', source: 'start_1', target: 'fetch_1' }],
    settings: { ...DEFAULT_SETTINGS },
  }
}

export type NodeCategory = 'source' | 'load' | 'extract' | 'process' | 'output'

export const CATEGORY_LABELS: Record<NodeCategory, string> = {
  source: 'Nguồn',
  load: 'Tải trang',
  extract: 'Trích xuất',
  process: 'Xử lý dữ liệu',
  output: 'Đầu ra',
}

export const CATEGORY_ORDER: readonly NodeCategory[] = ['source', 'load', 'extract', 'process', 'output']

export interface NodeMeta {
  title: string
  color: string
  icon: LucideIcon
  category: NodeCategory
  description: string
}

export const NODE_META: Record<NodeType, NodeMeta> = {
  start: {
    title: 'Start',
    color: '#16a34a',
    icon: Play,
    category: 'source',
    description: 'URL đầu vào: danh sách, pattern + ID, sitemap hoặc từ bảng có sẵn',
  },
  fetch: {
    title: 'Fetch',
    color: '#2563eb',
    icon: Download,
    category: 'load',
    description: 'Tải trang (HTTP tĩnh hoặc trình duyệt), hỗ trợ POST, header, thao tác',
  },
  paginate: {
    title: 'Paginate',
    color: '#7c3aed',
    icon: Layers,
    category: 'load',
    description: 'Đi qua các trang kế tiếp (nút next hoặc URL ?page=)',
  },
  discover: {
    title: 'Discover',
    color: '#9333ea',
    icon: ListTree,
    category: 'load',
    description: 'Crawl cả site theo link (BFS), lọc bằng regex, giới hạn độ sâu',
  },
  follow: {
    title: 'Follow',
    color: '#0891b2',
    icon: Link2,
    category: 'load',
    description: 'Đi theo link từ field, URL template hoặc selector',
  },
  extract: {
    title: 'Extract',
    color: '#ea580c',
    icon: Wand2,
    category: 'extract',
    description: 'Lấy field bằng CSS/XPath/regex/JSON path',
  },
  llm_extract: {
    title: 'LLM Extract',
    color: '#db2777',
    icon: Brain,
    category: 'extract',
    description: 'Để LLM đọc trang và trả về các field mô tả',
  },
  filter: {
    title: 'Filter',
    color: '#ca8a04',
    icon: Filter,
    category: 'process',
    description: 'Giữ bản ghi thoả điều kiện (bằng, chứa, regex, so sánh)',
  },
  transform: {
    title: 'Transform',
    color: '#65a30d',
    icon: ArrowRightLeft,
    category: 'process',
    description: 'Đặt, đổi tên, xoá field hoặc áp transform',
  },
  dedupe: {
    title: 'Dedupe',
    color: '#0d9488',
    icon: CopyMinus,
    category: 'process',
    description: 'Bỏ bản ghi trùng theo khoá',
  },
  split: {
    title: 'Split',
    color: '#4f46e5',
    icon: Scissors,
    category: 'process',
    description: 'Tách field danh sách thành nhiều bản ghi',
  },
  save: {
    title: 'Save',
    color: '#475569',
    icon: Database,
    category: 'output',
    description: 'Lưu vào bảng DB (schema tự động, chặt hoặc lai)',
  },
  webhook_out: {
    title: 'Webhook',
    color: '#be123c',
    icon: Send,
    category: 'output',
    description: 'POST bản ghi sang URL ngoài (N8N, Zapier, API)',
  },
}

