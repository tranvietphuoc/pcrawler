import type {
  BrowserAction,
  FieldRule,
  FlowDefinition,
  FlowSettings,
  NodeConfigMap,
  NotifyConfig,
  SessionConfig,
  NodeType,
  Transform,
} from '../types/flow'

export function defaultConfig<T extends NodeType>(type: T): NodeConfigMap[T] {
  const configs: NodeConfigMap = {
    start: { urls: ['https://example.com'], url_pattern: null, ids: [] },
    fetch: {
      render: 'auto',
      wait_for: null,
      wait_after_ms: 0,
      timeout_s: 60,
      actions: [],
      respect_robots: true,
      use_proxy: false,
      capture_json_url_contains: null,
    },
    paginate: {
      mode: 'next_selector',
      next_selector: 'a.next',
      url_template: null,
      start_page: 2,
      max_pages: 5,
    },
    extract: { item_selector: null, item_path: null, fields: [defaultField('title')] },
    llm_extract: {
      instructions: '',
      fields: [{ name: 'title', description: 'Tiêu đề chính của trang' }],
      multiple: false,
      max_chars: 20000,
    },
    follow: { url_field: 'url', link_selector: null, max_links: null },
    save: { table_name: 'crawled_data', unique_key: 'source_url' },
  }
  return configs[type]
}

export function defaultField(name: string): FieldRule {
  return {
    name,
    kind: 'css',
    selector: 'h1',
    attr: null,
    multiple: false,
    required: false,
    transforms: [],
  }
}

export function defaultTransform(): Transform {
  return { type: 'trim', pattern: null, replacement: '', group: 0, separator: ', ', value: null }
}

export function defaultAction(): BrowserAction {
  return { type: 'click', selector: '', value: null, times: 1, ms: 1000 }
}

export const DEFAULT_SETTINGS: FlowSettings = {
  max_concurrent: 5,
  max_items: null,
  delay_ms: 0,
  session: null,
  notify: null,
}

export function defaultSession(): SessionConfig {
  return { login_url: null, actions: [], success_selector: null, cookies: [], headers: {} }
}

export function defaultNotify(): NotifyConfig {
  return { webhook_url: '', on: ['failed', 'no_records'] }
}

export function emptyDefinition(): FlowDefinition {
  return {
    nodes: [
      {
        id: 'start_1',
        type: 'start',
        label: null,
        position: { x: 250, y: 40 },
        config: defaultConfig('start'),
      },
      {
        id: 'fetch_1',
        type: 'fetch',
        label: null,
        position: { x: 250, y: 200 },
        config: defaultConfig('fetch'),
      },
    ],
    edges: [{ id: 'e_start_1_fetch_1', source: 'start_1', target: 'fetch_1' }],
    settings: { ...DEFAULT_SETTINGS },
  }
}

interface NodeMeta {
  title: string
  color: string
  hint: string
}

export const NODE_META: Record<NodeType, NodeMeta> = {
  start: { title: 'Start', color: '#16a34a', hint: 'URL đầu vào' },
  fetch: { title: 'Fetch', color: '#2563eb', hint: 'Tải trang' },
  paginate: { title: 'Paginate', color: '#9333ea', hint: 'Phân trang' },
  extract: { title: 'Extract', color: '#ea580c', hint: 'Trích xuất field' },
  llm_extract: { title: 'LLM Extract', color: '#db2777', hint: 'Trích xuất bằng LLM' },
  follow: { title: 'Follow', color: '#0891b2', hint: 'Đi theo link' },
  save: { title: 'Save', color: '#4b5563', hint: 'Lưu vào bảng' },
}
