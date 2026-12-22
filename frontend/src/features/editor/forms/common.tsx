import { ChevronDown, ChevronUp, Plus, Trash2 } from 'lucide-react'
import type { ReactNode } from 'react'
import type { BrowserAction, BrowserActionType, DataRow, Transform, TransformType } from '../../../types/flow'
import { defaultAction, defaultTransform } from '../../../lib/defaults'
import { Button } from '../../../components/ui/Button'
import {
  NumberInput,
  Select,
  SelectorInput,
  TextInput,
  moveItem,
  removeAt,
  replaceAt,
  type PickFn,
} from '../../../components/ui/form'

/** Shared context every node form may use. */
export interface FormContext {
  pick: PickFn
  llmEnabled: boolean | null
  tables: string[]
  previewRecords: DataRow[]
  /** Errors for this node from the last validation (already formatted). */
  errors: string[]
}

export interface FormProps<C> {
  config: C
  onChange: (config: C) => void
  ctx: FormContext
}

export const FIELD_LIST_ID = 'pc-field-names'

/** Card with reorder/remove controls for list editors. */
export function ItemCard({
  title,
  children,
  index,
  count,
  onMove,
  onRemove,
  removable = true,
}: {
  title: ReactNode
  children: ReactNode
  index: number
  count: number
  onMove: (to: number) => void
  onRemove: () => void
  removable?: boolean
}) {
  return (
    <div className="item-card">
      <div className="item-card-head">
        <span className="item-card-title">{title}</span>
        <div className="item-card-actions">
          <Button variant="ghost" size="sm" icon={ChevronUp} disabled={index === 0} onClick={() => onMove(index - 1)} aria-label="Lên" />
          <Button
            variant="ghost"
            size="sm"
            icon={ChevronDown}
            disabled={index === count - 1}
            onClick={() => onMove(index + 1)}
            aria-label="Xuống"
          />
          <Button variant="ghost" size="sm" icon={Trash2} disabled={!removable} onClick={onRemove} aria-label="Xoá" />
        </div>
      </div>
      <div className="item-card-body">{children}</div>
    </div>
  )
}

export function AddButton({ onClick, children }: { onClick: () => void; children: ReactNode }) {
  return (
    <Button size="sm" variant="ghost" icon={Plus} onClick={onClick}>
      {children}
    </Button>
  )
}

// ------------------------------------------------------------------ actions

const ACTION_TYPES: readonly BrowserActionType[] = ['click', 'type', 'scroll', 'wait', 'wait_for']
const ACTION_LABELS: Record<BrowserActionType, string> = {
  click: 'Click',
  type: 'Gõ chữ',
  scroll: 'Cuộn xuống',
  wait: 'Chờ',
  wait_for: 'Chờ selector',
}

export function ActionsEditor({
  actions,
  onChange,
  pick,
  validateValue,
}: {
  actions: BrowserAction[]
  onChange: (actions: BrowserAction[]) => void
  pick: PickFn
  validateValue?: (action: BrowserAction) => string | null
}) {
  return (
    <div className="stack-sm">
      {actions.map((action, i) => {
        const needsSelector = action.type === 'click' || action.type === 'type' || action.type === 'wait_for'
        const warning = validateValue ? validateValue(action) : null
        const set = (a: BrowserAction) => onChange(replaceAt(actions, i, a))
        return (
          <ItemCard
            key={i}
            title={`${i + 1}. ${ACTION_LABELS[action.type]}`}
            index={i}
            count={actions.length}
            onMove={(to) => onChange(moveItem(actions, i, to))}
            onRemove={() => onChange(removeAt(actions, i))}
          >
            <div className="grid grid-3">
              <Select label="Loại" value={action.type} options={ACTION_TYPES} format={(t) => ACTION_LABELS[t]} onChange={(type) => set({ ...action, type })} />
              <NumberInput label="Lặp" value={action.times} min={1} max={100} onChange={(v) => set({ ...action, times: v ?? 1 })} />
              <NumberInput label="Chờ sau (ms)" value={action.ms} min={0} max={60000} onChange={(v) => set({ ...action, ms: v ?? 0 })} />
            </div>
            {needsSelector && <SelectorInput label="Selector" value={action.selector} pick={pick} onChange={(selector) => set({ ...action, selector })} />}
            {action.type === 'type' && (
              <TextInput label="Giá trị" value={action.value} nullable placeholder="{{secret:NAME}} cho mật khẩu" onChange={(value) => set({ ...action, value })} />
            )}
            {warning && <p className="text-warning">{warning}</p>}
          </ItemCard>
        )
      })}
      <AddButton onClick={() => onChange([...actions, defaultAction()])}>Thêm thao tác</AddButton>
    </div>
  )
}

// --------------------------------------------------------------- transforms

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

const TRANSFORM_LABELS: Record<TransformType, string> = {
  trim: 'Cắt khoảng trắng',
  lower: 'Chữ thường',
  upper: 'Chữ hoa',
  number: 'Thành số',
  regex: 'Regex lấy nhóm',
  replace: 'Thay thế (regex)',
  absolute_url: 'URL tuyệt đối',
  join: 'Nối danh sách',
  first: 'Lấy phần tử đầu',
  default: 'Giá trị mặc định',
}

export function TransformsEditor({ transforms, onChange }: { transforms: Transform[]; onChange: (t: Transform[]) => void }) {
  return (
    <div className="stack-sm">
      {transforms.map((t, i) => {
        const set = (nt: Transform) => onChange(replaceAt(transforms, i, nt))
        return (
          <div className="transform-row" key={i}>
            <Select value={t.type} options={TRANSFORM_TYPES} format={(x) => TRANSFORM_LABELS[x]} onChange={(type) => set({ ...t, type })} />
            {(t.type === 'regex' || t.type === 'replace') && (
              <input className="input mono" placeholder="pattern" value={t.pattern ?? ''} onChange={(e) => set({ ...t, pattern: e.target.value || null })} />
            )}
            {t.type === 'regex' && (
              <input className="input narrow" type="number" min={0} title="group" value={t.group} onChange={(e) => set({ ...t, group: Number(e.target.value) || 0 })} />
            )}
            {t.type === 'replace' && (
              <input className="input" placeholder="thay bằng" value={t.replacement} onChange={(e) => set({ ...t, replacement: e.target.value })} />
            )}
            {t.type === 'join' && (
              <input className="input narrow" placeholder=", " value={t.separator} onChange={(e) => set({ ...t, separator: e.target.value })} />
            )}
            {t.type === 'default' && (
              <input className="input" placeholder="giá trị" value={t.value ?? ''} onChange={(e) => set({ ...t, value: e.target.value || null })} />
            )}
            <Button variant="ghost" size="sm" icon={Trash2} aria-label="Xoá" onClick={() => onChange(removeAt(transforms, i))} />
          </div>
        )
      })}
      <AddButton onClick={() => onChange([...transforms, defaultTransform()])}>Thêm transform</AddButton>
    </div>
  )
}

export const JSON_PATH_HINT = 'Khi trang là JSON, giá trị là JSON path (vd: next_url, links[*].href)'
