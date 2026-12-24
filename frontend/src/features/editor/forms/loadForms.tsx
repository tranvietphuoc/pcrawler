import { useEffect, useState } from 'react'
import { api, attempt } from '../../../api/client'
import { Callout } from '../../../components/ui/Feedback'
import { Section } from '../../../components/ui/Section'
import {
  Field,
  Grid,
  KeyValueEditor,
  LinesInput,
  NumberInput,
  Segmented,
  Select,
  SelectorInput,
  Switch,
  TextArea,
  TextInput,
} from '../../../components/ui/form'
import type {
  DiscoverConfig,
  FetchConfig,
  FollowConfig,
  HttpMethod,
  PaginateConfig,
  RenderMode,
  StartConfig,
} from '../../../types/flow'
import { ActionsEditor, FIELD_LIST_ID, JSON_PATH_HINT, type FormProps } from './common'

// ------------------------------------------------------------------- start

function TableColumnPicker({ config, onChange, tables }: { config: StartConfig; onChange: (c: StartConfig) => void; tables: string[] }) {
  const [columns, setColumns] = useState<string[]>([])
  const table = config.from_table

  useEffect(() => {
    if (!table) return
    let cancelled = false
    void attempt(api.tableSchema(table)).then((res) => {
      if (!cancelled && res.ok) setColumns(res.value.map((c) => c.name))
    })
    return () => {
      cancelled = true
    }
  }, [table])

  const NONE = ''
  return (
    <Grid>
      <Select
        label="Bảng"
        value={table ?? NONE}
        options={[NONE, ...tables]}
        format={(t) => t || '— không dùng —'}
        onChange={(t) => onChange({ ...config, from_table: t || null, from_column: t ? config.from_column : null })}
      />
      <Select
        label="Cột chứa URL"
        value={config.from_column ?? NONE}
        options={[NONE, ...(table ? columns : [])]}
        format={(c) => c || '— chọn cột —'}
        onChange={(c) => onChange({ ...config, from_column: c || null })}
      />
    </Grid>
  )
}

export function StartForm({ config, onChange, ctx }: FormProps<StartConfig>) {
  return (
    <>
      <Section title="Danh sách URL">
        <LinesInput label="URLs (mỗi dòng 1 URL)" value={config.urls} placeholder="https://site.com/page" onChange={(urls) => onChange({ ...config, urls })} />
      </Section>
      <Section title="Pattern + ID" defaultOpen={Boolean(config.url_pattern)} description="Sinh URL từ mẫu chứa {id} và danh sách ID.">
        <TextInput
          label="URL pattern"
          value={config.url_pattern}
          nullable
          mono
          placeholder="https://site.com/item/{id}"
          onChange={(url_pattern) => onChange({ ...config, url_pattern })}
        />
        <LinesInput label="IDs (mỗi dòng 1 ID)" value={config.ids} onChange={(ids) => onChange({ ...config, ids })} />
      </Section>
      <Section title="Sitemap" defaultOpen={Boolean(config.sitemap_url)} description="Đọc <loc> từ sitemap.xml hoặc sitemap index (hỗ trợ .gz).">
        <TextInput label="Sitemap URL" value={config.sitemap_url} nullable mono placeholder="https://site.com/sitemap.xml" onChange={(sitemap_url) => onChange({ ...config, sitemap_url })} />
        <TextInput label="Lọc URL (regex)" value={config.sitemap_filter} nullable mono placeholder="/san-pham/" onChange={(sitemap_filter) => onChange({ ...config, sitemap_filter })} />
      </Section>
      <Section title="Từ bảng có sẵn" defaultOpen={Boolean(config.from_table)} description="Nối crawl: lấy URL từ một cột của bảng đã lưu trước đó.">
        <TableColumnPicker config={config} onChange={onChange} tables={ctx.tables} />
      </Section>
      <NumberInput label="Giới hạn số URL" value={config.max_urls} min={1} nullable placeholder="không giới hạn" onChange={(max_urls) => onChange({ ...config, max_urls })} />
    </>
  )
}

// ------------------------------------------------------------------- fetch

const RENDER_LABELS: Record<RenderMode, string> = { auto: 'Tự động', static: 'HTTP tĩnh', browser: 'Trình duyệt' }

export function FetchForm({ config, onChange, ctx }: FormProps<FetchConfig>) {
  const browserOnly = Boolean(config.capture_json_url_contains)
  const render = browserOnly ? 'browser' : config.render
  return (
    <>
      <Section title="Cách tải">
        <Segmented
          label="Render"
          value={render}
          options={['auto', 'static', 'browser'] as const}
          format={(r) => RENDER_LABELS[r]}
          hint="Tự động: thử HTTP trước, trang trống (JS) thì chuyển sang trình duyệt"
          onChange={(r) => onChange({ ...config, render: r })}
        />
        <Grid>
          <NumberInput label="Timeout (giây)" value={config.timeout_s} min={5} max={300} onChange={(v) => onChange({ ...config, timeout_s: v ?? 60 })} />
          <NumberInput label="Thử lại khi lỗi" value={config.retries} min={0} max={10} hint="Lỗi mạng, 429, 5xx" onChange={(v) => onChange({ ...config, retries: v ?? 0 })} />
        </Grid>
        <Switch label="Tuân thủ robots.txt" checked={config.respect_robots} onChange={(respect_robots) => onChange({ ...config, respect_robots })} />
        <Switch label="Dùng proxy xoay vòng" checked={config.use_proxy} onChange={(use_proxy) => onChange({ ...config, use_proxy })} />
      </Section>

      <Section title="HTTP request" defaultOpen={config.method !== 'GET' || Object.keys(config.headers).length > 0}>
        <Segmented<HttpMethod> label="Method" value={config.method} options={['GET', 'POST']} onChange={(method) => onChange({ ...config, method })} />
        <KeyValueEditor
          label="Headers"
          value={config.headers}
          keyPlaceholder="Authorization"
          valuePlaceholder="Bearer {{secret:TOKEN}}"
          onChange={(headers) => onChange({ ...config, headers })}
        />
        {config.method === 'POST' && (
          <TextArea
            label="Body"
            value={config.body}
            nullable
            mono
            rows={5}
            placeholder={'{"page": 1, "keyword": "{keyword}"}'}
            hint="{field} được thay bằng giá trị của bản ghi đầu vào"
            onChange={(body) => onChange({ ...config, body })}
          />
        )}
      </Section>

      <Section title="Trình duyệt" defaultOpen={render === 'browser' || config.actions.length > 0}>
        {render === 'static' && <Callout tone="warning">Các mục dưới chỉ có tác dụng khi render bằng trình duyệt.</Callout>}
        <SelectorInput label="Chờ selector xuất hiện" value={config.wait_for} nullable pick={ctx.pick} onChange={(wait_for) => onChange({ ...config, wait_for })} />
        <NumberInput label="Chờ thêm sau khi tải (ms)" value={config.wait_after_ms} min={0} max={60000} onChange={(v) => onChange({ ...config, wait_after_ms: v ?? 0 })} />
        <TextInput
          label="Bắt JSON (XHR) có URL chứa"
          value={config.capture_json_url_contains}
          nullable
          mono
          placeholder="/api/products"
          hint="Gom các response JSON khớp thành mảng làm nội dung trang (dùng item path / field kiểu json). Tự chuyển sang trình duyệt."
          onChange={(capture_json_url_contains) =>
            onChange({ ...config, capture_json_url_contains, render: capture_json_url_contains ? 'browser' : config.render })
          }
        />
        <Field label="Thao tác sau khi tải" hint="Click, gõ, cuộn… theo thứ tự" group>
          <ActionsEditor actions={config.actions} pick={ctx.pick} onChange={(actions) => onChange({ ...config, actions })} />
        </Field>
      </Section>
    </>
  )
}

// ---------------------------------------------------------------- paginate

export function PaginateForm({ config, onChange, ctx }: FormProps<PaginateConfig>) {
  return (
    <Section title="Phân trang">
      <Segmented
        label="Kiểu"
        value={config.mode}
        options={['next_selector', 'url_template'] as const}
        format={(m) => (m === 'next_selector' ? 'Nút trang sau' : 'URL template')}
        onChange={(mode) => onChange({ ...config, mode })}
      />
      {config.mode === 'next_selector' ? (
        <SelectorInput
          label="Selector link trang sau"
          value={config.next_selector}
          nullable
          hint={JSON_PATH_HINT}
          pick={ctx.pick}
          onChange={(next_selector) => onChange({ ...config, next_selector })}
        />
      ) : (
        <Grid>
          <TextInput
            label="URL template"
            value={config.url_template}
            nullable
            mono
            placeholder="https://site.com/list?page={page}"
            onChange={(url_template) => onChange({ ...config, url_template })}
          />
          <NumberInput label="Trang bắt đầu" value={config.start_page} min={0} onChange={(v) => onChange({ ...config, start_page: v ?? 2 })} />
        </Grid>
      )}
      <NumberInput label="Số trang tối đa" value={config.max_pages} min={1} max={10000} onChange={(v) => onChange({ ...config, max_pages: v ?? 1 })} />
    </Section>
  )
}

// ---------------------------------------------------------------- discover

export function DiscoverForm({ config, onChange, ctx }: FormProps<DiscoverConfig>) {
  return (
    <>
      <Section title="Phạm vi crawl" description="Từ mỗi trang, tìm link và tải tiếp (theo chiều rộng) cho tới độ sâu tối đa.">
        <SelectorInput label="Selector link" value={config.link_selector} pick={ctx.pick} onChange={(v) => onChange({ ...config, link_selector: v ?? 'a[href]' })} />
        <Switch label="Chỉ trong cùng domain" checked={config.same_domain} onChange={(same_domain) => onChange({ ...config, same_domain })} />
        <Grid>
          <NumberInput label="Độ sâu tối đa" value={config.max_depth} min={1} max={20} onChange={(v) => onChange({ ...config, max_depth: v ?? 1 })} />
          <NumberInput label="Số trang tối đa" value={config.max_pages} min={1} max={100000} onChange={(v) => onChange({ ...config, max_pages: v ?? 1 })} />
        </Grid>
      </Section>
      <Section title="Lọc URL (regex)">
        <TextInput label="Chỉ crawl URL khớp" value={config.include_pattern} nullable mono placeholder="/blog/|/tin-tuc/" onChange={(include_pattern) => onChange({ ...config, include_pattern })} />
        <TextInput label="Bỏ qua URL khớp" value={config.exclude_pattern} nullable mono placeholder="\\.(pdf|jpg)$|/login" onChange={(exclude_pattern) => onChange({ ...config, exclude_pattern })} />
      </Section>
    </>
  )
}

// ------------------------------------------------------------------ follow

type FollowMode = 'field' | 'template' | 'links'
const FOLLOW_LABELS: Record<FollowMode, string> = { field: 'Field bản ghi', template: 'URL template', links: 'Link trên trang' }

function followMode(c: FollowConfig): FollowMode {
  if (c.url_template !== null) return 'template'
  if (c.link_selector !== null) return 'links'
  return 'field'
}

export function FollowForm({ config, onChange, ctx }: FormProps<FollowConfig>) {
  const mode = followMode(config)
  const setMode = (m: FollowMode) =>
    onChange({
      ...config,
      url_field: m === 'field' ? (config.url_field ?? 'url') : null,
      url_template: m === 'template' ? (config.url_template ?? 'https://site.com/item/{id}') : null,
      link_selector: m === 'links' ? (config.link_selector ?? 'a') : null,
    })
  return (
    <Section title="Nguồn URL">
      <Segmented value={mode} options={['field', 'template', 'links'] as const} format={(m) => FOLLOW_LABELS[m]} onChange={setMode} />
      {mode === 'field' && (
        <TextInput
          label="Field chứa URL"
          value={config.url_field}
          list={FIELD_LIST_ID}
          hint="Tên field từ node Extract phía trước (vd: attr=href)"
          onChange={(url_field) => onChange({ ...config, url_field: url_field ?? '' })}
        />
      )}
      {mode === 'template' && (
        <TextInput
          label="URL template"
          value={config.url_template}
          mono
          placeholder="https://api.site.com/item/{id}?lang={lang}"
          hint="{field} lấy từ bản ghi đầu vào"
          onChange={(url_template) => onChange({ ...config, url_template: url_template ?? '' })}
        />
      )}
      {mode === 'links' && (
        <SelectorInput
          label="Selector link"
          value={config.link_selector}
          hint={JSON_PATH_HINT}
          pick={ctx.pick}
          onChange={(link_selector) => onChange({ ...config, link_selector: link_selector ?? '' })}
        />
      )}
      <NumberInput label="Số link tối đa mỗi đầu vào" value={config.max_links} min={1} nullable placeholder="không giới hạn" onChange={(max_links) => onChange({ ...config, max_links })} />
    </Section>
  )
}
