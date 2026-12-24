import { ChevronDown, ChevronUp, Sparkles, Trash2 } from 'lucide-react'
import { Button } from '../../../components/ui/Button'
import { Callout } from '../../../components/ui/Feedback'
import { Section } from '../../../components/ui/Section'
import {
  Field,
  KeyValueEditor,
  NumberInput,
  Segmented,
  Select,
  Switch,
  TextInput,
  moveItem,
  removeAt,
  replaceAt,
} from '../../../components/ui/form'
import { defaultColumn } from '../../../lib/defaults'
import {
  COLUMN_TYPES,
  IDENTIFIER_RE,
  type CellValue,
  type ColumnDef,
  type ColumnType,
  type DataRow,
  type SaveConfig,
  type SchemaMode,
  type WebhookOutConfig,
} from '../../../types/flow'
import { AddButton, type FormProps } from './common'

const MODE_LABELS: Record<SchemaMode, string> = { auto: 'Tự động', strict: 'Chặt', hybrid: 'Lai' }
const MODE_HELP: Record<SchemaMode, string> = {
  auto: 'Mỗi field mới tự thành một cột TEXT. Nhanh, không cần khai báo.',
  strict: 'Chỉ lưu các cột đã khai báo, giá trị được ép kiểu. Field khác bị bỏ.',
  hybrid: 'Cột khai báo có kiểu + mọi field khác gom vào cột JSON `_extra`. Dùng khi số field không cố định.',
}
const TYPE_LABELS: Record<ColumnType, string> = {
  text: 'Text',
  integer: 'Số nguyên',
  float: 'Số thực',
  boolean: 'Boolean',
  datetime: 'Ngày giờ',
  json: 'JSON',
}
const META_COLUMNS = new Set(['_execution_id', '_crawled_at', '_extra'])

function inferType(values: CellValue[]): ColumnType {
  const present = values.filter((v) => v !== null && v !== '')
  if (present.length === 0) return 'text'
  if (present.every((v) => typeof v === 'boolean' || v === 'true' || v === 'false')) return 'boolean'
  if (present.every((v) => typeof v === 'object')) return 'json'
  const nums = present.map((v) => (typeof v === 'number' ? v : typeof v === 'string' && /^-?\d+(\.\d+)?$/.test(v.trim()) ? Number(v) : NaN))
  if (nums.every((n) => !Number.isNaN(n))) return nums.every(Number.isInteger) ? 'integer' : 'float'
  if (present.every((v) => typeof v === 'string' && /^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2})?/.test(v))) return 'datetime'
  return 'text'
}

export function inferColumns(records: DataRow[], existing: ColumnDef[]): ColumnDef[] {
  const known = new Set(existing.map((c) => c.name))
  const keys = Array.from(new Set(records.flatMap((r) => Object.keys(r))))
  const added = keys
    .filter((k) => !known.has(k) && !META_COLUMNS.has(k) && IDENTIFIER_RE.test(k))
    .map((k) => ({ ...defaultColumn(k), type: inferType(records.map((r) => r[k] ?? null)) }))
  return [...existing, ...added]
}

function SchemaEditor({ columns, onChange, records }: { columns: ColumnDef[]; onChange: (c: ColumnDef[]) => void; records: DataRow[] }) {
  return (
    <div className="stack-sm">
      {columns.length > 0 && (
        <table className="schema-table">
          <thead>
            <tr>
              <th>Tên cột</th>
              <th>Kiểu</th>
              <th title="Bản ghi thiếu giá trị sẽ bị bỏ qua">Bắt buộc</th>
              <th title="Tạo index để lọc/tìm nhanh">Index</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {columns.map((col, i) => {
              const set = (c: ColumnDef) => onChange(replaceAt(columns, i, c))
              const invalid = !IDENTIFIER_RE.test(col.name)
              return (
                <tr key={i}>
                  <td>
                    <input className={`input mono ${invalid ? 'invalid' : ''}`} value={col.name} onChange={(e) => set({ ...col, name: e.target.value })} />
                  </td>
                  <td>
                    <Select value={col.type} options={COLUMN_TYPES} format={(t) => TYPE_LABELS[t]} onChange={(type) => set({ ...col, type })} />
                  </td>
                  <td className="center">
                    <input type="checkbox" checked={col.required} onChange={(e) => set({ ...col, required: e.target.checked })} />
                  </td>
                  <td className="center">
                    <input type="checkbox" checked={col.index} onChange={(e) => set({ ...col, index: e.target.checked })} />
                  </td>
                  <td className="row-actions">
                    <Button variant="ghost" size="sm" icon={ChevronUp} disabled={i === 0} onClick={() => onChange(moveItem(columns, i, i - 1))} aria-label="Lên" />
                    <Button variant="ghost" size="sm" icon={ChevronDown} disabled={i === columns.length - 1} onClick={() => onChange(moveItem(columns, i, i + 1))} aria-label="Xuống" />
                    <Button variant="ghost" size="sm" icon={Trash2} onClick={() => onChange(removeAt(columns, i))} aria-label="Xoá" />
                  </td>
                </tr>
              )
            })}
          </tbody>
        </table>
      )}
      <div className="row-gap">
        <AddButton onClick={() => onChange([...columns, defaultColumn(`col_${columns.length + 1}`)])}>Thêm cột</AddButton>
        <Button
          size="sm"
          variant="ghost"
          icon={Sparkles}
          disabled={records.length === 0}
          title={records.length === 0 ? 'Chạy Preview trước để có dữ liệu mẫu' : 'Thêm các field có trong kết quả Preview'}
          onClick={() => onChange(inferColumns(records, columns))}
        >
          Lấy cột từ Preview
        </Button>
      </div>
    </div>
  )
}

export function SaveForm({ config, onChange, ctx }: FormProps<SaveConfig>) {
  const typed = config.schema_mode !== 'auto'
  const keyOptions = Array.from(new Set(['source_url', ...config.columns.map((c) => c.name)]))
  const keyInvalid = typed && !keyOptions.includes(config.unique_key)
  return (
    <>
      <Section title="Bảng đích">
        <TextInput
          label="Tên bảng"
          value={config.table_name}
          mono
          error={IDENTIFIER_RE.test(config.table_name) ? null : 'Chỉ chữ, số, gạch dưới; không bắt đầu bằng số'}
          onChange={(table_name) => onChange({ ...config, table_name: table_name ?? '' })}
        />
        {typed ? (
          <Select
            label="Khoá duy nhất (upsert)"
            value={keyInvalid ? 'source_url' : config.unique_key}
            options={keyOptions}
            hint="Bản ghi cùng khoá sẽ được cập nhật thay vì thêm mới"
            onChange={(unique_key) => onChange({ ...config, unique_key })}
          />
        ) : (
          <TextInput
            label="Khoá duy nhất (upsert)"
            value={config.unique_key}
            mono
            hint="Bản ghi cùng khoá sẽ được cập nhật thay vì thêm mới"
            onChange={(unique_key) => onChange({ ...config, unique_key: unique_key ?? 'source_url' })}
          />
        )}
        <Switch
          label="Thêm cột metadata"
          hint="_execution_id (lọc/xuất theo lần chạy) và _crawled_at"
          checked={config.add_metadata}
          onChange={(add_metadata) => onChange({ ...config, add_metadata })}
        />
      </Section>
      <Section title="Schema">
        <Segmented
          label="Chế độ"
          value={config.schema_mode}
          options={['auto', 'strict', 'hybrid'] as const}
          format={(m) => MODE_LABELS[m]}
          hint={MODE_HELP[config.schema_mode]}
          onChange={(schema_mode) => onChange({ ...config, schema_mode })}
        />
        {typed && config.columns.length === 0 && <Callout tone="warning">Chế độ này cần khai báo ít nhất một cột.</Callout>}
        <Field label="Cột" group hint={typed ? undefined : 'Không bắt buộc ở chế độ Tự động; khai báo để cố định kiểu dữ liệu cho các cột quan trọng.'}>
          <SchemaEditor columns={config.columns} records={ctx.previewRecords} onChange={(columns) => onChange({ ...config, columns })} />
        </Field>
      </Section>
    </>
  )
}

export function WebhookOutForm({ config, onChange }: FormProps<WebhookOutConfig>) {
  return (
    <Section title="Gửi dữ liệu ra ngoài" description="POST JSON {records: [...]} theo lô tới URL (N8N, Zapier, API của bạn).">
      <TextInput
        label="URL"
        value={config.url}
        mono
        type="url"
        error={/^https?:\/\/.+/.test(config.url) ? null : 'Cần URL http(s)'}
        onChange={(url) => onChange({ ...config, url: url ?? '' })}
      />
      <KeyValueEditor label="Headers" value={config.headers} valuePlaceholder="{{secret:TOKEN}}" onChange={(headers) => onChange({ ...config, headers })} />
      <NumberInput label="Số bản ghi mỗi lô" value={config.batch_size} min={1} max={1000} onChange={(v) => onChange({ ...config, batch_size: v ?? 50 })} />
    </Section>
  )
}
