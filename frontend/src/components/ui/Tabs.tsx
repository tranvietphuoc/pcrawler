import type { ReactNode } from 'react'

export interface TabItem<K extends string> {
  key: K
  label: ReactNode
}

interface TabsProps<K extends string> {
  items: readonly TabItem<K>[]
  value: K
  onChange: (key: K) => void
  size?: 'sm' | 'md'
}

export function Tabs<K extends string>({ items, value, onChange, size = 'md' }: TabsProps<K>) {
  return (
    <div className={`tabs tabs-${size}`} role="tablist">
      {items.map((item) => (
        <button
          key={item.key}
          role="tab"
          type="button"
          aria-selected={item.key === value}
          className={item.key === value ? 'tab active' : 'tab'}
          onClick={() => onChange(item.key)}
        >
          {item.label}
        </button>
      ))}
    </div>
  )
}
