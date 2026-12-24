import { useId, type ReactNode } from 'react'
import { RefreshCw } from 'lucide-react'
import { Button } from '../../components/ui/Button'
import { Field } from '../../components/ui/form'

interface ModelComboboxProps {
  label: ReactNode
  value: string | null
  models: string[]
  onChange: (value: string | null) => void
  placeholder?: string
  hint?: ReactNode
  loading?: boolean
  onReload?: () => void
}

/** Free-text model input with type-to-filter suggestions from the provider. */
export function ModelCombobox({ label, value, models, onChange, placeholder, hint, loading, onReload }: ModelComboboxProps) {
  const listId = useId()
  return (
    <Field label={label} hint={hint ?? (models.length ? `${models.length} model gợi ý — gõ để lọc` : undefined)}>
      <div className="input-group">
        <input
          className="input mono"
          list={listId}
          value={value ?? ''}
          placeholder={placeholder}
          onChange={(e) => onChange(e.target.value === '' ? null : e.target.value)}
        />
        {onReload && (
          <Button
            size="sm"
            icon={RefreshCw}
            loading={loading}
            title="Tải lại danh sách model"
            onClick={(e) => {
              e.preventDefault()
              onReload()
            }}
          />
        )}
      </div>
      <datalist id={listId}>
        {models.map((m) => (
          <option key={m} value={m} />
        ))}
      </datalist>
    </Field>
  )
}
