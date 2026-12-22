import { useState, type ReactNode } from 'react'

export type PickFn = (title: string, scopeSelector: string | null, onPick: (selector: string) => void) => void

interface LabeledProps {
  label: string
  hint?: string
  children: ReactNode
}

export function Labeled({ label, hint, children }: LabeledProps) {
  return (
    <label className="field">
      <span className="field-label">{label}</span>
      {children}
      {hint && <span className="field-hint">{hint}</span>}
    </label>
  )
}

interface TextInputProps {
  label: string
  value: string | null
  onChange: (value: string | null) => void
  placeholder?: string
  hint?: string
  /** Empty string becomes null (optional fields in the schema). */
  nullable?: boolean
}

export function TextInput({ label, value, onChange, placeholder, hint, nullable }: TextInputProps) {
  return (
    <Labeled label={label} hint={hint}>
      <input
        value={value ?? ''}
        placeholder={placeholder}
        onChange={(e) => onChange(nullable && e.target.value === '' ? null : e.target.value)}
      />
    </Labeled>
  )
}

interface NumberInputProps {
  label: string
  value: number | null
  onChange: (value: number | null) => void
  min?: number
  max?: number
  nullable?: boolean
  hint?: string
}

export function NumberInput({ label, value, onChange, min, max, nullable, hint }: NumberInputProps) {
  return (
    <Labeled label={label} hint={hint}>
      <input
        type="number"
        value={value ?? ''}
        min={min}
        max={max}
        onChange={(e) => {
          if (e.target.value === '') {
            onChange(nullable ? null : (min ?? 0))
            return
          }
          onChange(Number(e.target.value))
        }}
      />
    </Labeled>
  )
}

interface CheckboxProps {
  label: string
  checked: boolean
  onChange: (checked: boolean) => void
}

export function Checkbox({ label, checked, onChange }: CheckboxProps) {
  return (
    <label className="check">
      <input type="checkbox" checked={checked} onChange={(e) => onChange(e.target.checked)} />
      {label}
    </label>
  )
}

interface SelectProps<T extends string> {
  label: string
  value: T
  options: readonly T[]
  onChange: (value: T) => void
  format?: (value: T) => string
}

export function Select<T extends string>({ label, value, options, onChange, format }: SelectProps<T>) {
  return (
    <Labeled label={label}>
      <select
        value={value}
        onChange={(e) => {
          const next = options.find((o) => o === e.target.value)
          if (next) onChange(next)
        }}
      >
        {options.map((o) => (
          <option key={o} value={o}>
            {format ? format(o) : o}
          </option>
        ))}
      </select>
    </Labeled>
  )
}

interface SelectorInputProps {
  label: string
  value: string | null
  onChange: (value: string | null) => void
  pick: PickFn
  scopeSelector?: string | null
  placeholder?: string
  hint?: string
  nullable?: boolean
}

export function SelectorInput({
  label,
  value,
  onChange,
  pick,
  scopeSelector = null,
  placeholder,
  hint,
  nullable,
}: SelectorInputProps) {
  return (
    <Labeled label={label} hint={hint}>
      <div className="row">
        <input
          className="grow mono"
          value={value ?? ''}
          placeholder={placeholder}
          onChange={(e) => onChange(nullable && e.target.value === '' ? null : e.target.value)}
        />
        <button type="button" onClick={() => pick(label, scopeSelector, (s) => onChange(s))}>
          Chọn trên trang
        </button>
      </div>
    </Labeled>
  )
}

export function linesToList(text: string): string[] {
  return text
    .split('\n')
    .map((l) => l.trim())
    .filter((l) => l.length > 0)
}

interface LinesInputProps {
  label: string
  value: string[]
  onChange: (value: string[]) => void
  hint?: string
}

/** One item per line; keeps a local draft so typing newlines isn't swallowed. */
export function LinesInput({ label, value, onChange, hint }: LinesInputProps) {
  const [draft, setDraft] = useState(value.join('\n'))
  return (
    <Labeled label={label} hint={hint}>
      <textarea
        rows={5}
        className="mono"
        value={draft}
        onChange={(e) => {
          setDraft(e.target.value)
          onChange(linesToList(e.target.value))
        }}
      />
    </Labeled>
  )
}
