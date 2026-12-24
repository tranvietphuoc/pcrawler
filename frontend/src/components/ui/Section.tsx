import { useState, type ReactNode } from 'react'
import { ChevronRight } from 'lucide-react'

interface SectionProps {
  title: ReactNode
  children: ReactNode
  defaultOpen?: boolean
  actions?: ReactNode
  description?: ReactNode
}

/** Titled form group; collapsible when `defaultOpen` is provided. */
export function Section({ title, children, defaultOpen, actions, description }: SectionProps) {
  const collapsible = defaultOpen !== undefined
  const [open, setOpen] = useState(defaultOpen ?? true)
  return (
    <section className="section">
      <div className="section-head">
        {collapsible ? (
          <button type="button" className="section-toggle" onClick={() => setOpen(!open)}>
            <ChevronRight size={14} className={open ? 'rot90' : ''} />
            {title}
          </button>
        ) : (
          <span className="section-title">{title}</span>
        )}
        {actions && <div className="section-actions">{actions}</div>}
      </div>
      {description && open && <p className="section-desc">{description}</p>}
      {open && <div className="section-body">{children}</div>}
    </section>
  )
}
