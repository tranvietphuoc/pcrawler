import { Callout } from '../../../components/ui/Feedback'
import { Section } from '../../../components/ui/Section'
import {
  Checkbox,
  Field,
  Grid,
  NumberInput,
  Select,
  SelectorInput,
  Switch,
  TextArea,
  TextInput,
  moveItem,
  removeAt,
  replaceAt,
  type PickFn,
} from '../../../components/ui/form'
import { defaultField } from '../../../lib/defaults'
import type { ExtractConfig, FieldKind, FieldRule, LlmExtractConfig } from '../../../types/flow'
import { AddButton, ItemCard, TransformsEditor, type FormProps } from './common'

const FIELD_KINDS: readonly FieldKind[] = ['css', 'xpath', 'json', 'regex', 'emails', 'phones']
const KIND_LABELS: Record<FieldKind, string> = {
  css: 'CSS selector',
  xpath: 'XPath',
  json: 'JSON path',
  regex: 'Regex trên text',
  emails: 'Email tự động',
  phones: 'SĐT tự động',
}

function FieldEditor({ field, itemSelector, onChange, pick }: { field: FieldRule; itemSelector: string | null; onChange: (f: FieldRule) => void; pick: PickFn }) {
  return (
    <>
      <Grid>
        <TextInput label="Tên cột" value={field.name} mono onChange={(name) => onChange({ ...field, name: name ?? '' })} />
        <Select label="Cách lấy" value={field.kind} options={FIELD_KINDS} format={(k) => KIND_LABELS[k]} onChange={(kind) => onChange({ ...field, kind })} />
      </Grid>
      {field.kind === 'css' && (
        <SelectorInput
          label="Selector"
          value={field.selector}
          pick={pick}
          pickTitle={`Field "${field.name}"`}
          scopeSelector={itemSelector}
          hint={itemSelector ? `Tương đối trong mỗi "${itemSelector}"` : undefined}
          onChange={(selector) => onChange({ ...field, selector: selector ?? '' })}
        />
      )}
      {(field.kind === 'xpath' || field.kind === 'json' || field.kind === 'regex') && (
        <TextInput
          label={KIND_LABELS[field.kind]}
          value={field.selector}
          mono
          placeholder={field.kind === 'json' ? 'price.amount, tags[*].name' : field.kind === 'xpath' ? "//th[text()='SKU']/following-sibling::td" : 'Mã: (\\w+)'}
          onChange={(selector) => onChange({ ...field, selector: selector ?? '' })}
        />
      )}
      {(field.kind === 'css' || field.kind === 'xpath') && (
        <TextInput
          label="Thuộc tính"
          value={field.attr}
          nullable
          mono
          placeholder="text (mặc định) · html · href · src · data-id"
          onChange={(attr) => onChange({ ...field, attr })}
        />
      )}
      <div className="inline-checks">
        <Checkbox label="Nhiều giá trị" checked={field.multiple} onChange={(multiple) => onChange({ ...field, multiple })} />
        <Checkbox label="Bắt buộc (bỏ bản ghi nếu trống)" checked={field.required} onChange={(required) => onChange({ ...field, required })} />
      </div>
      <Field label="Transform" hint="Áp dụng lần lượt lên giá trị">
        <TransformsEditor transforms={field.transforms} onChange={(transforms) => onChange({ ...field, transforms })} />
      </Field>
    </>
  )
}

export function ExtractForm({ config, onChange, ctx }: FormProps<ExtractConfig>) {
  const fields = config.fields
  return (
    <>
      <Section title="Phạm vi bản ghi" description="Để trống = 1 bản ghi mỗi trang. Có giá trị = 1 bản ghi cho mỗi phần tử khớp.">
        <SelectorInput
          label="Item selector (HTML)"
          value={config.item_selector}
          nullable
          pick={ctx.pick}
          placeholder=".product-card"
          onChange={(item_selector) => onChange({ ...config, item_selector })}
        />
        <TextInput
          label="Item path (JSON)"
          value={config.item_path}
          nullable
          mono
          placeholder="data.items[*]"
          hint="Khi trang là JSON: a.b, [n] chỉ số, [*] tất cả"
          onChange={(item_path) => onChange({ ...config, item_path })}
        />
      </Section>
      <Section
        title={`Fields (${fields.length})`}
        actions={<AddButton onClick={() => onChange({ ...config, fields: [...fields, defaultField(`field_${fields.length + 1}`)] })}>Thêm field</AddButton>}
      >
        <div className="stack-sm">
          {fields.map((field, i) => (
            <ItemCard
              key={i}
              title={<span className="mono">{field.name || '(chưa đặt tên)'}</span>}
              index={i}
              count={fields.length}
              removable={fields.length > 1}
              onMove={(to) => onChange({ ...config, fields: moveItem(fields, i, to) })}
              onRemove={() => onChange({ ...config, fields: removeAt(fields, i) })}
            >
              <FieldEditor
                field={field}
                itemSelector={config.item_selector}
                pick={ctx.pick}
                onChange={(f) => onChange({ ...config, fields: replaceAt(fields, i, f) })}
              />
            </ItemCard>
          ))}
        </div>
      </Section>
    </>
  )
}

export function LlmExtractForm({ config, onChange, ctx }: FormProps<LlmExtractConfig>) {
  const fields = config.fields
  return (
    <>
      {ctx.llmEnabled === false && <Callout tone="warning">Chưa cấu hình LLM_BASE_URL/LLM_MODEL trên server.</Callout>}
      <Section title="Yêu cầu">
        <TextArea
          label="Hướng dẫn cho LLM"
          value={config.instructions}
          rows={4}
          placeholder="Trang là hồ sơ doanh nghiệp. Lấy thông tin liên hệ chính."
          onChange={(v) => onChange({ ...config, instructions: v ?? '' })}
        />
        <Switch
          label="Trang chứa nhiều bản ghi"
          hint="LLM trả về một danh sách; mỗi phần tử thành một bản ghi"
          checked={config.multiple}
          onChange={(multiple) => onChange({ ...config, multiple })}
        />
      </Section>
      <Section
        title={`Fields (${fields.length})`}
        actions={<AddButton onClick={() => onChange({ ...config, fields: [...fields, { name: `field_${fields.length + 1}`, description: '' }] })}>Thêm field</AddButton>}
      >
        <div className="stack-sm">
          {fields.map((field, i) => (
            <ItemCard
              key={i}
              title={<span className="mono">{field.name}</span>}
              index={i}
              count={fields.length}
              removable={fields.length > 1}
              onMove={(to) => onChange({ ...config, fields: moveItem(fields, i, to) })}
              onRemove={() => onChange({ ...config, fields: removeAt(fields, i) })}
            >
              <Grid>
                <TextInput label="Tên cột" value={field.name} mono onChange={(name) => onChange({ ...config, fields: replaceAt(fields, i, { ...field, name: name ?? '' }) })} />
                <TextInput
                  label="Mô tả"
                  value={field.description}
                  placeholder="vd: số điện thoại liên hệ"
                  onChange={(description) => onChange({ ...config, fields: replaceAt(fields, i, { ...field, description: description ?? '' }) })}
                />
              </Grid>
            </ItemCard>
          ))}
        </div>
      </Section>
      <Section title="Nâng cao" defaultOpen={false}>
        <NumberInput label="Số ký tự tối đa gửi cho LLM" value={config.max_chars} min={500} max={200000} onChange={(v) => onChange({ ...config, max_chars: v ?? 20000 })} />
      </Section>
    </>
  )
}
