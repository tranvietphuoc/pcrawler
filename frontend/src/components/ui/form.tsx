import { useId, useState, type ReactNode } from 'react'
import { Crosshair, Plus, Trash2 } from 'lucide-react'
import { Button } from './Button'

export type PickFn = (title: string, scopeSelector: string | null, onPick: (selector: string) => void) => void

interface FieldProps {
  label: ReactNode
  hint?: ReactNode
  error?: string | null
  children: ReactNode
  className?: string
  /**
   * Composite control (buttons, several inputs, list editors): render a labelled
   * group instead of <label>. A <label> forwards clicks on its text to the first
   * labelable descendant, e.g. clicking "Render" would select the first option.
   */
  group?: boolean
}

export function Field({ label, hint, error, children, className = '', group = false }: FieldProps) {
  const labelId = useId()
  const footer = error ? <span className="field-error">{error}</span> : hint ? <span className="field-hint">{hint}</span> : null
  if (group) {
    return (
      <div className={`field ${className}`} role="group" aria-labelledby={labelId}>
        <span className="field-label" id={labelId}>
          {label}
        </span>
        {children}
        {footer}
      </div>
    )
  }
  return (
    <label className={`field ${className}`}>
      <span className="field-label">{label}</span>
      {children}
      {footer}
    </label>
  )
}

export function Grid({ children, cols = 2 }: { children: ReactNode; cols?: 2 | 3 | 4 }) {
  return <div className={`grid grid-${cols}`}>{children}</div>
}

interface TextInputProps {
  label: ReactNode
  value: string | null
  onChange: (value: string | null) => void
  placeholder?: string
  hint?: ReactNode
  error?: string | null
  /** Empty string becomes null (optional fields in the schema). */
  nullable?: boolean
  mono?: boolean
  type?: 'text' | 'password' | 'url'
  /** id of a <datalist> with suggestions */
  list?: string
}

export function TextInput({ label, value, onChange, placeholder, hint, error, nullable, mono, type = 'text', list }: TextInputProps) {
  return (
    <Field label={label} hint={hint} error={error}>
      <input
        type={type}
        className={`input ${mono ? 'mono' : ''} ${error ? 'invalid' : ''}`}
        value={value ?? ''}
        placeholder={placeholder}
        list={list}
        onChange={(e) => onChange(nullable && e.target.value === '' ? null : e.target.value)}
      />
    </Field>
  )
}

interface TextAreaProps {
  label: ReactNode
  value: string | null
  onChange: (value: string | null) => void
  rows?: number
  placeholder?: string
  hint?: ReactNode
  nullable?: boolean
  mono?: boolean
}

export function TextArea({ label, value, onChange, rows = 4, placeholder, hint, nullable, mono }: TextAreaProps) {
  return (
    <Field label={label} hint={hint}>
      <textarea
        className={`input ${mono ? 'mono' : ''}`}
        rows={rows}
        value={value ?? ''}
        placeholder={placeholder}
        onChange={(e) => onChange(nullable && e.target.value === '' ? null : e.target.value)}
      />
    </Field>
  )
}

interface NumberInputProps {
  label: ReactNode
  value: number | null
  onChange: (value: number | null) => void
  min?: number
  max?: number
  nullable?: boolean
  hint?: ReactNode
  placeholder?: string
}

export function NumberInput({ label, value, onChange, min, max, nullable, hint, placeholder }: NumberInputProps) {
  return (
    <Field label={label} hint={hint}>
      <input
        type="number"
        className="input"
        value={value ?? ''}
        min={min}
        max={max}
        placeholder={placeholder}
        onChange={(e) => {
          if (e.target.value === '') {
            onChange(nullable ? null : (min ?? 0))
            return
          }
          onChange(Number(e.target.value))
        }}
      />
    </Field>
  )
}

interface SwitchProps {
  label: ReactNode
  checked: boolean
  onChange: (checked: boolean) => void
  hint?: ReactNode
}

export function Switch({ label, checked, onChange, hint }: SwitchProps) {
  return (
    <label className="switch-row">
      <span className="switch">
        <input type="checkbox" checked={checked} onChange={(e) => onChange(e.target.checked)} />
        <span className="switch-track" />
      </span>
      <span>
        <span className="switch-label">{label}</span>
        {hint && <span className="field-hint block">{hint}</span>}
      </span>
    </label>
  )
}

export function Checkbox({ label, checked, onChange }: { label: ReactNode; checked: boolean; onChange: (v: boolean) => void }) {
  return (
    <label className="check">
      <input type="checkbox" checked={checked} onChange={(e) => onChange(e.target.checked)} />
      {label}
    </label>
  )
}

interface SelectProps<T extends string> {
  label?: ReactNode
  value: T
  options: readonly T[]
  onChange: (value: T) => void
  format?: (value: T) => string
  hint?: ReactNode
}

export function Select<T extends string>({ label, value, options, onChange, format, hint }: SelectProps<T>) {
  const control = (
    <select
      className="input"
      value={value}
      onChange={(e) => {
        const next = options.find((o) => o === e.target.value)
        if (next !== undefined) onChange(next)
      }}
    >
      {options.map((o) => (
        <option key={o} value={o}>
          {format ? format(o) : o}
        </option>
      ))}
    </select>
  )
  return label === undefined ? control : <Field label={label} hint={hint}>{control}</Field>
}

interface SegmentedProps<T extends string> {
  label?: ReactNode
  value: T
  options: readonly T[]
  onChange: (value: T) => void
  format?: (value: T) => string
  hint?: ReactNode
}

export function Segmented<T extends string>({ label, value, options, onChange, format, hint }: SegmentedProps<T>) {
  const control = (
    <div className="segmented" role="radiogroup">
      {options.map((o) => (
        <button
          key={o}
          type="button"
          role="radio"
          aria-checked={o === value}
          className={o === value ? 'active' : ''}
          onClick={() => onChange(o)}
        >
          {format ? format(o) : o}
        </button>
      ))}
    </div>
  )
  return label === undefined ? control : (
    <Field label={label} hint={hint} group>
      {control}
    </Field>
  )
}

interface SelectorInputProps {
  label: ReactNode
  value: string | null
  onChange: (value: string | null) => void
  pick?: PickFn
  pickTitle?: string
  scopeSelector?: string | null
  placeholder?: string
  hint?: ReactNode
  error?: string | null
  nullable?: boolean
}

export function SelectorInput({
  label,
  value,
  onChange,
  pick,
  pickTitle,
  scopeSelector = null,
  placeholder,
  hint,
  error,
  nullable,
}: SelectorInputProps) {
  return (
    <Field label={label} hint={hint} error={error}>
      <div className="input-group">
        <input
          className={`input mono ${error ? 'invalid' : ''}`}
          value={value ?? ''}
          placeholder={placeholder}
          onChange={(e) => onChange(nullable && e.target.value === '' ? null : e.target.value)}
        />
        {pick && (
          <Button
            size="sm"
            icon={Crosshair}
            title="Chọn phần tử trên trang"
            onClick={(e) => {
              e.preventDefault()
              pick(pickTitle ?? (typeof label === 'string' ? label : 'Selector'), scopeSelector, (s) => onChange(s))
            }}
          >
            Chọn
          </Button>
        )}
      </div>
    </Field>
  )
}

export function linesToList(text: string): string[] {
  return text
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l.length > 0)
}

interface LinesInputProps {
  label: ReactNode
  value: string[]
  onChange: (value: string[]) => void
  hint?: ReactNode
  placeholder?: string
  rows?: number
}

/** One item per line; keeps a local draft so typing newlines isn't swallowed. */
export function LinesInput({ label, value, onChange, hint, placeholder, rows = 4 }: LinesInputProps) {
  const [draft, setDraft] = useState(value.join('\n'))
  return (
    <Field label={label} hint={hint ?? `${value.length} dòng`}>
      <textarea
        rows={rows}
        className="input mono"
        value={draft}
        placeholder={placeholder}
        onChange={(e) => {
          setDraft(e.target.value)
          onChange(linesToList(e.target.value))
        }}
      />
    </Field>
  )
}

interface KeyValueEditorProps {
  label: ReactNode
  value: Record<string, string>
  onChange: (value: Record<string, string>) => void
  keyPlaceholder?: string
  valuePlaceholder?: string
  hint?: ReactNode
}

/** Ordered pairs locally so editing a key doesn't reorder or merge rows mid-typing. */
export function KeyValueEditor({ label, value, onChange, keyPlaceholder = 'Tên', valuePlaceholder = 'Giá trị', hint }: KeyValueEditorProps) {
  const [pairs, setPairs] = useState<Array<[string, string]>>(() => Object.entries(value))
  const commit = (next: Array<[string, string]>) => {
    setPairs(next)
    onChange(Object.fromEntries(next.filter(([k]) => k.trim() !== '')))
  }
  return (
    <Field label={label} hint={hint} group>
      <div className="kv">
        {pairs.map(([k, v], i) => (
          <div className="kv-row" key={i}>
            <input
              className="input mono"
              value={k}
              placeholder={keyPlaceholder}
              onChange={(e) => commit(pairs.map((p, j) => (j === i ? [e.target.value, p[1]] : p)))}
            />
            <input
              className="input mono"
              value={v}
              placeholder={valuePlaceholder}
              onChange={(e) => commit(pairs.map((p, j) => (j === i ? [p[0], e.target.value] : p)))}
            />
            <Button
              variant="ghost"
              size="sm"
              icon={Trash2}
              aria-label="Xoá"
              onClick={(e) => {
                e.preventDefault()
                commit(pairs.filter((_, j) => j !== i))
              }}
            />
          </div>
        ))}
        <Button
          size="sm"
          variant="ghost"
          icon={Plus}
          onClick={(e) => {
            e.preventDefault()
            setPairs([...pairs, ['', '']])
          }}
        >
          Thêm
        </Button>
      </div>
    </Field>
  )
}

export function replaceAt<T>(list: T[], index: number, item: T): T[] {
  return list.map((x, i) => (i === index ? item : x))
}

export function removeAt<T>(list: T[], index: number): T[] {
  return list.filter((_, i) => i !== index)
}

export function moveItem<T>(list: T[], from: number, to: number): T[] {
  if (to < 0 || to >= list.length) return list
  const next = [...list]
  const [item] = next.splice(from, 1)
  next.splice(to, 0, item)
  return next
}
