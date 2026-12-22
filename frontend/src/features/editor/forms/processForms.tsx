import { Section } from '../../../components/ui/Section'
import {
  Field,
  Grid,
  Segmented,
  Select,
  TextInput,
  moveItem,
  removeAt,
  replaceAt,
} from '../../../components/ui/form'
import { defaultCondition, defaultTransformOp } from '../../../lib/defaults'
import {
  CONDITION_OPS,
  type ConditionOp,
  type DedupeConfig,
  type FilterConfig,
  type SplitConfig,
  type TransformConfig,
  type TransformOp,
  type TransformOpType,
} from '../../../types/flow'
import { AddButton, FIELD_LIST_ID, ItemCard, TransformsEditor, type FormProps } from './common'

const OP_LABELS: Record<ConditionOp, string> = {
  exists: 'có giá trị',
  not_exists: 'trống',
  equals: '=',
  not_equals: '≠',
  contains: 'chứa',
  not_contains: 'không chứa',
  regex: 'khớp regex',
  gt: '>',
  gte: '≥',
  lt: '<',
  lte: '≤',
}

export function FilterForm({ config, onChange }: FormProps<FilterConfig>) {
  const conditions = config.conditions
  return (
    <Section
      title="Điều kiện giữ bản ghi"
      actions={<AddButton onClick={() => onChange({ ...config, conditions: [...conditions, defaultCondition()] })}>Thêm</AddButton>}
    >
      <Segmented
        label="Kết hợp"
        value={config.match}
        options={['all', 'any'] as const}
        format={(m) => (m === 'all' ? 'Thoả tất cả' : 'Thoả bất kỳ')}
        onChange={(match) => onChange({ ...config, match })}
      />
      <div className="stack-sm">
        {conditions.map((c, i) => {
          const needsValue = c.op !== 'exists' && c.op !== 'not_exists'
          const set = (next: typeof c) => onChange({ ...config, conditions: replaceAt(conditions, i, next) })
          return (
            <div className="condition-row" key={i}>
              <input className="input mono" list={FIELD_LIST_ID} placeholder="field" value={c.field} onChange={(e) => set({ ...c, field: e.target.value })} />
              <Select value={c.op} options={CONDITION_OPS} format={(o) => OP_LABELS[o]} onChange={(op) => set({ ...c, op, value: op === 'exists' || op === 'not_exists' ? null : (c.value ?? '') })} />
              {needsValue ? (
                <input className="input" placeholder="giá trị" value={c.value ?? ''} onChange={(e) => set({ ...c, value: e.target.value })} />
              ) : (
                <span />
              )}
              <button type="button" className="link-danger" disabled={conditions.length <= 1} onClick={() => onChange({ ...config, conditions: removeAt(conditions, i) })}>
                Xoá
              </button>
            </div>
          )
        })}
      </div>
    </Section>
  )
}

const TRANSFORM_OPS: readonly TransformOpType[] = ['set', 'rename', 'delete', 'apply']
const TRANSFORM_OP_LABELS: Record<TransformOpType, string> = {
  set: 'Đặt giá trị',
  rename: 'Đổi tên',
  delete: 'Xoá field',
  apply: 'Áp transform',
}

function TransformOpEditor({ op, onChange }: { op: TransformOp; onChange: (op: TransformOp) => void }) {
  return (
    <>
      <Grid>
        <Select label="Thao tác" value={op.op} options={TRANSFORM_OPS} format={(o) => TRANSFORM_OP_LABELS[o]} onChange={(o) => onChange({ ...op, op: o })} />
        <TextInput label="Field" value={op.field} mono list={FIELD_LIST_ID} onChange={(field) => onChange({ ...op, field: field ?? '' })} />
      </Grid>
      {op.op === 'rename' && <TextInput label="Tên mới" value={op.to} nullable mono onChange={(to) => onChange({ ...op, to })} />}
      {op.op === 'set' && (
        <TextInput
          label="Giá trị / template"
          value={op.template}
          nullable
          mono
          placeholder="{first_name} {last_name}"
          hint="{field} lấy giá trị field khác; không có {} là hằng số"
          onChange={(template) => onChange({ ...op, template })}
        />
      )}
      {(op.op === 'apply' || op.op === 'set') && (
        <Field label="Transform" group>
          <TransformsEditor transforms={op.transforms} onChange={(transforms) => onChange({ ...op, transforms })} />
        </Field>
      )}
    </>
  )
}

export function TransformForm({ config, onChange }: FormProps<TransformConfig>) {
  const ops = config.operations
  return (
    <Section
      title={`Thao tác (${ops.length})`}
      description="Chạy lần lượt trên mỗi bản ghi."
      actions={<AddButton onClick={() => onChange({ operations: [...ops, defaultTransformOp()] })}>Thêm</AddButton>}
    >
      <div className="stack-sm">
        {ops.map((op, i) => (
          <ItemCard
            key={i}
            title={`${TRANSFORM_OP_LABELS[op.op]} · ${op.field}`}
            index={i}
            count={ops.length}
            removable={ops.length > 1}
            onMove={(to) => onChange({ operations: moveItem(ops, i, to) })}
            onRemove={() => onChange({ operations: removeAt(ops, i) })}
          >
            <TransformOpEditor op={op} onChange={(next) => onChange({ operations: replaceAt(ops, i, next) })} />
          </ItemCard>
        ))}
      </div>
    </Section>
  )
}

export function DedupeForm({ config, onChange }: FormProps<DedupeConfig>) {
  return (
    <Section title="Khoá so trùng" description="Bản ghi có cùng giá trị ở tất cả các khoá sẽ bị bỏ (trong một lần chạy).">
      <div className="stack-sm">
        {config.keys.map((k, i) => (
          <div className="kv-row" key={i}>
            <input className="input mono" list={FIELD_LIST_ID} value={k} onChange={(e) => onChange({ keys: replaceAt(config.keys, i, e.target.value) })} />
            <button type="button" className="link-danger" disabled={config.keys.length <= 1} onClick={() => onChange({ keys: removeAt(config.keys, i) })}>
              Xoá
            </button>
          </div>
        ))}
        <AddButton onClick={() => onChange({ keys: [...config.keys, ''] })}>Thêm khoá</AddButton>
      </div>
    </Section>
  )
}

export function SplitForm({ config, onChange }: FormProps<SplitConfig>) {
  return (
    <Section title="Tách bản ghi" description="Mỗi phần tử của field danh sách thành một bản ghi riêng; các field khác được giữ nguyên.">
      <TextInput label="Field danh sách" value={config.field} mono list={FIELD_LIST_ID} onChange={(field) => onChange({ ...config, field: field ?? '' })} />
      <Grid>
        <TextInput
          label="Ký tự tách (chuỗi)"
          value={config.separator}
          nullable
          placeholder="để trống: chỉ tách list/JSON array"
          onChange={(separator) => onChange({ ...config, separator })}
        />
        <TextInput label="Lưu vào field" value={config.as_field} nullable mono placeholder="(giữ tên cũ)" onChange={(as_field) => onChange({ ...config, as_field })} />
      </Grid>
    </Section>
  )
}
