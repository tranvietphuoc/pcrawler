import type {
  BrowserAction,
  BrowserActionType,
  ExtractConfig,
  FetchConfig,
  FieldKind,
  FieldRule,
  FollowConfig,
  PaginateConfig,
  SaveConfig,
  StartConfig,
  Transform,
  TransformType,
} from '../../types/flow'
import { defaultAction, defaultField, defaultTransform } from '../../lib/defaults'
import {
  Checkbox,
  LinesInput,
  NumberInput,
  Select,
  SelectorInput,
  TextInput,
  type PickFn,
} from './inputs'

interface FormProps<C> {
  config: C
  onChange: (config: C) => void
  pick: PickFn
}

function replaceAt<T>(list: T[], index: number, item: T): T[] {
  return list.map((x, i) => (i === index ? item : x))
}

function removeAt<T>(list: T[], index: number): T[] {
  return list.filter((_, i) => i !== index)
}

// ------------------------------------------------------------------ start

export function StartForm({ config, onChange }: FormProps<StartConfig>) {
  return (
    <>
      <LinesInput label="URLs (mỗi dòng 1 URL)" value={config.urls} onChange={(urls) => onChange({ ...config, urls })} />
      <TextInput
        label="URL pattern"
        value={config.url_pattern}
        nullable
        placeholder="https://site.com/item/{id}"
        hint="Dùng cùng danh sách ID bên dưới, phải chứa {id}"
        onChange={(url_pattern) => onChange({ ...config, url_pattern })}
      />
      <LinesInput label="IDs (mỗi dòng 1 ID)" value={config.ids} onChange={(ids) => onChange({ ...config, ids })} />
    </>
  )
}

// ------------------------------------------------------------------ fetch

const ACTION_TYPES: readonly BrowserActionType[] = ['click', 'type', 'scroll', 'wait', 'wait_for']

function ActionEditor({
  action,
  onChange,
  onRemove,
  pick,
}: {
  action: BrowserAction
  onChange: (a: BrowserAction) => void
  onRemove: () => void
  pick: PickFn
}) {
  const needsSelector = action.type === 'click' || action.type === 'type' || action.type === 'wait_for'
  return (
    <div className="card">
      <div className="row">
        <Select label="Loại" value={action.type} options={ACTION_TYPES} onChange={(type) => onChange({ ...action, type })} />
        <NumberInput label="Lặp" value={action.times} min={1} max={100} onChange={(v) => onChange({ ...action, times: v ?? 1 })} />
        <NumberInput label="Chờ (ms)" value={action.ms} min={0} max={60000} onChange={(v) => onChange({ ...action, ms: v ?? 0 })} />
        <button className="ghost danger" onClick={onRemove}>
          Xoá
        </button>
      </div>
      {needsSelector && (
        <SelectorInput label="Selector" value={action.selector} pick={pick} onChange={(selector) => onChange({ ...action, selector })} />
      )}
      {action.type === 'type' && (
        <TextInput label="Giá trị" value={action.value} nullable onChange={(value) => onChange({ ...action, value })} />
      )}
    </div>
  )
}

const RENDER_MODES = ['auto', 'static', 'browser'] as const

export function FetchForm({ config, onChange, pick }: FormProps<FetchConfig>) {
  return (
    <>
      <Select
        label="Render"
        value={config.capture_json_url_contains ? 'browser' : config.render}
        options={RENDER_MODES}
        onChange={(render) => onChange({ ...config, render })}
      />
      <TextInput
        label="Bắt JSON (XHR) có URL chứa"
        value={config.capture_json_url_contains}
        nullable
        placeholder="/api/products"
        hint="Chỉ với browser: response JSON khớp sẽ được gom thành mảng làm nội dung trang (dùng item path / field kiểu json). Bật mục này sẽ dùng render=browser."
        onChange={(capture_json_url_contains) =>
          onChange({
            ...config,
            capture_json_url_contains,
            render: capture_json_url_contains ? 'browser' : config.render,
          })
        }
      />
      <SelectorInput
        label="Chờ selector (browser)"
        value={config.wait_for}
        nullable
        pick={pick}
        onChange={(wait_for) => onChange({ ...config, wait_for })}
      />
      <div className="row">
        <NumberInput label="Chờ sau load (ms)" value={config.wait_after_ms} min={0} max={60000} onChange={(v) => onChange({ ...config, wait_after_ms: v ?? 0 })} />
        <NumberInput label="Timeout (s)" value={config.timeout_s} min={5} max={300} onChange={(v) => onChange({ ...config, timeout_s: v ?? 60 })} />
      </div>
      <Checkbox label="Tuân thủ robots.txt" checked={config.respect_robots} onChange={(respect_robots) => onChange({ ...config, respect_robots })} />
      <Checkbox label="Dùng proxy xoay vòng" checked={config.use_proxy} onChange={(use_proxy) => onChange({ ...config, use_proxy })} />
      <div className="section-title">
        Thao tác trình duyệt
        <button onClick={() => onChange({ ...config, actions: [...config.actions, defaultAction()] })}>+ Thêm</button>
      </div>
      {config.actions.map((action, i) => (
        <ActionEditor
          key={i}
          action={action}
          pick={pick}
          onChange={(a) => onChange({ ...config, actions: replaceAt(config.actions, i, a) })}
          onRemove={() => onChange({ ...config, actions: removeAt(config.actions, i) })}
        />
      ))}
    </>
  )
}

// --------------------------------------------------------------- paginate

const PAGINATE_MODES = ['next_selector', 'url_template'] as const

export function PaginateForm({ config, onChange, pick }: FormProps<PaginateConfig>) {
  return (
    <>
      <Select label="Kiểu" value={config.mode} options={PAGINATE_MODES} onChange={(mode) => onChange({ ...config, mode })} />
      {config.mode === 'next_selector' ? (
        <SelectorInput
          label="Selector link trang sau"
          value={config.next_selector}
          nullable
          hint={JSON_PATH_HINT}
          pick={pick}
          onChange={(next_selector) => onChange({ ...config, next_selector })}
        />
      ) : (
        <>
          <TextInput
            label="URL template"
            value={config.url_template}
            nullable
            placeholder="https://site.com/list?page={page}"
            onChange={(url_template) => onChange({ ...config, url_template })}
          />
          <NumberInput label="Trang bắt đầu" value={config.start_page} min={0} onChange={(v) => onChange({ ...config, start_page: v ?? 2 })} />
        </>
      )}
      <NumberInput label="Số trang tối đa" value={config.max_pages} min={1} max={10000} onChange={(v) => onChange({ ...config, max_pages: v ?? 1 })} />
    </>
  )
}

// ---------------------------------------------------------------- extract

const FIELD_KINDS: readonly FieldKind[] = ['css', 'xpath', 'regex', 'emails', 'phones', 'json']
const JSON_PATH_HINT = 'Khi trang là JSON, giá trị này được hiểu là JSON path (vd: next_url, links[*].href)'
const TRANSFORM_TYPES: readonly TransformType[] = [
  'trim',
  'lower',
  'upper',
  'number',
  'regex',
  'replace',
  'absolute_url',
  'join',
  'first',
  'default',
]

function TransformEditor({
  transform,
  onChange,
  onRemove,
}: {
  transform: Transform
  onChange: (t: Transform) => void
  onRemove: () => void
}) {
  return (
    <div className="row transform">
      <Select label="Transform" value={transform.type} options={TRANSFORM_TYPES} onChange={(type) => onChange({ ...transform, type })} />
      {(transform.type === 'regex' || transform.type === 'replace') && (
        <TextInput label="Pattern" value={transform.pattern} nullable onChange={(pattern) => onChange({ ...transform, pattern })} />
      )}
      {transform.type === 'regex' && (
        <NumberInput label="Group" value={transform.group} min={0} onChange={(v) => onChange({ ...transform, group: v ?? 0 })} />
      )}
      {transform.type === 'replace' && (
        <TextInput label="Thay bằng" value={transform.replacement} onChange={(v) => onChange({ ...transform, replacement: v ?? '' })} />
      )}
      {transform.type === 'join' && (
        <TextInput label="Ngăn cách" value={transform.separator} onChange={(v) => onChange({ ...transform, separator: v ?? '' })} />
      )}
      {transform.type === 'default' && (
        <TextInput label="Giá trị" value={transform.value} nullable onChange={(value) => onChange({ ...transform, value })} />
      )}
      <button className="ghost danger" onClick={onRemove}>
        ✕
      </button>
    </div>
  )
}

function FieldEditor({
  field,
  itemSelector,
  onChange,
  onRemove,
  pick,
}: {
  field: FieldRule
  itemSelector: string | null
  onChange: (f: FieldRule) => void
  onRemove: () => void
  pick: PickFn
}) {
  const usesSelector = field.kind !== 'emails' && field.kind !== 'phones'
  return (
    <div className="card">
      <div className="row">
        <TextInput label="Tên" value={field.name} onChange={(name) => onChange({ ...field, name: name ?? '' })} />
        <Select label="Kiểu" value={field.kind} options={FIELD_KINDS} onChange={(kind) => onChange({ ...field, kind })} />
        <button className="ghost danger" onClick={onRemove}>
          Xoá
        </button>
      </div>
      {usesSelector &&
        (field.kind === 'css' ? (
          <SelectorInput
            label="Selector"
            value={field.selector}
            pick={pick}
            scopeSelector={itemSelector}
            onChange={(selector) => onChange({ ...field, selector: selector ?? '' })}
          />
        ) : (
          <TextInput
            label={field.kind === 'regex' ? 'Regex (trên text trang)' : field.kind === 'json' ? 'JSON path' : 'XPath'}
            value={field.selector}
            placeholder={field.kind === 'json' ? 'price.amount, tags[*].name' : undefined}
            onChange={(selector) => onChange({ ...field, selector: selector ?? '' })}
          />
        ))}
      {(field.kind === 'css' || field.kind === 'xpath') && (
        <TextInput
          label="Thuộc tính"
          value={field.attr}
          nullable
          placeholder="text (mặc định), html, href, src…"
          onChange={(attr) => onChange({ ...field, attr })}
        />
      )}
      <div className="row">
        <Checkbox label="Nhiều giá trị" checked={field.multiple} onChange={(multiple) => onChange({ ...field, multiple })} />
        <Checkbox label="Bắt buộc" checked={field.required} onChange={(required) => onChange({ ...field, required })} />
        <button onClick={() => onChange({ ...field, transforms: [...field.transforms, defaultTransform()] })}>+ Transform</button>
      </div>
      {field.transforms.map((t, i) => (
        <TransformEditor
          key={i}
          transform={t}
          onChange={(nt) => onChange({ ...field, transforms: replaceAt(field.transforms, i, nt) })}
          onRemove={() => onChange({ ...field, transforms: removeAt(field.transforms, i) })}
        />
      ))}
    </div>
  )
}

export function ExtractForm({ config, onChange, pick }: FormProps<ExtractConfig>) {
  return (
    <>
      <SelectorInput
        label="Item selector"
        value={config.item_selector}
        nullable
        pick={pick}
        hint="Để trống = 1 bản ghi mỗi trang; có giá trị = 1 bản ghi mỗi phần tử khớp"
        onChange={(item_selector) => onChange({ ...config, item_selector })}
      />
      <TextInput
        label="Item path (JSON)"
        value={config.item_path}
        nullable
        placeholder="data.items[*]"
        hint="Dùng khi trang là JSON: key dạng a.b, [n] chỉ số, [*] tất cả"
        onChange={(item_path) => onChange({ ...config, item_path })}
      />
      <div className="section-title">
        Fields
        <button onClick={() => onChange({ ...config, fields: [...config.fields, defaultField(`field_${config.fields.length + 1}`)] })}>
          + Thêm
        </button>
      </div>
      {config.fields.map((field, i) => (
        <FieldEditor
          key={i}
          field={field}
          itemSelector={config.item_selector}
          pick={pick}
          onChange={(f) => onChange({ ...config, fields: replaceAt(config.fields, i, f) })}
          onRemove={() => onChange({ ...config, fields: removeAt(config.fields, i) })}
        />
      ))}
    </>
  )
}

// ----------------------------------------------------------------- follow

export function FollowForm({ config, onChange, pick }: FormProps<FollowConfig>) {
  const byField = config.url_field !== null
  return (
    <>
      <Select
        label="Nguồn URL"
        value={byField ? 'record_field' : 'page_links'}
        options={['record_field', 'page_links'] as const}
        onChange={(mode) =>
          onChange(
            mode === 'record_field'
              ? { ...config, url_field: config.url_field ?? 'url', link_selector: null }
              : { ...config, url_field: null, link_selector: config.link_selector ?? 'a' },
          )
        }
      />
      {byField ? (
        <TextInput
          label="Field chứa URL"
          value={config.url_field}
          hint="Tên field từ node Extract phía trước (vd: dùng attr=href)"
          onChange={(url_field) => onChange({ ...config, url_field: url_field ?? '' })}
        />
      ) : (
        <SelectorInput
          label="Selector link"
          value={config.link_selector}
          hint={JSON_PATH_HINT}
          pick={pick}
          onChange={(link_selector) => onChange({ ...config, link_selector: link_selector ?? '' })}
        />
      )}
      <NumberInput label="Số link tối đa" value={config.max_links} min={1} nullable onChange={(max_links) => onChange({ ...config, max_links })} />
    </>
  )
}

// ------------------------------------------------------------------- save

export function SaveForm({ config, onChange }: FormProps<SaveConfig>) {
  return (
    <>
      <TextInput
        label="Tên bảng"
        value={config.table_name}
        hint="Chữ, số, gạch dưới; không bắt đầu bằng số"
        onChange={(table_name) => onChange({ ...config, table_name: table_name ?? '' })}
      />
      <TextInput
        label="Khoá duy nhất (upsert)"
        value={config.unique_key}
        onChange={(unique_key) => onChange({ ...config, unique_key: unique_key ?? '' })}
      />
    </>
  )
}
