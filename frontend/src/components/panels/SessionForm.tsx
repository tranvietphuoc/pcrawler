import { useState } from 'react'
import type { BrowserAction, CookieDef, SessionConfig } from '../../types/flow'
import { defaultSession } from '../../lib/defaults'
import { Checkbox, SelectorInput, TextInput, type PickFn } from './inputs'
import { ActionsEditor } from './NodeForms'

interface SessionFormProps {
  value: SessionConfig | null
  onChange: (value: SessionConfig | null) => void
  secrets: string[]
  pick: PickFn
}

const SECRET_PREFIX = '{{secret:'

function secretRef(name: string): string {
  return `{{secret:${name}}}`
}

// Password typed in plain text instead of a {{secret:NAME}} placeholder
function rawSecretWarning(action: BrowserAction): string | null {
  const looksLikePassword = action.type === 'type' && (action.selector ?? '').toLowerCase().includes('pass')
  if (looksLikePassword && action.value && !action.value.includes(SECRET_PREFIX)) {
    return 'Mật khẩu đang lưu dạng plain text trong flow — nên dùng {{secret:NAME}}'
  }
  return null
}

function CookieRow({
  cookie,
  onChange,
  onRemove,
}: {
  cookie: CookieDef
  onChange: (cookie: CookieDef) => void
  onRemove: () => void
}) {
  return (
    <div className="card">
      <div className="row">
        <TextInput label="Tên" value={cookie.name} onChange={(name) => onChange({ ...cookie, name: name ?? '' })} />
        <TextInput
          label="Domain"
          value={cookie.domain}
          placeholder=".example.com"
          onChange={(domain) => onChange({ ...cookie, domain: domain ?? '' })}
        />
        <button className="ghost danger" onClick={onRemove}>
          Xoá
        </button>
      </div>
      <div className="row">
        <TextInput
          label="Giá trị"
          value={cookie.value}
          placeholder="{{secret:SESSION_COOKIE}}"
          onChange={(value) => onChange({ ...cookie, value: value ?? '' })}
        />
        <TextInput label="Path" value={cookie.path} onChange={(path) => onChange({ ...cookie, path: path ?? '/' })} />
      </div>
    </div>
  )
}

function HeadersEditor({
  headers,
  onChange,
}: {
  headers: Record<string, string>
  onChange: (headers: Record<string, string>) => void
}) {
  const entries = Object.entries(headers)
  const update = (next: Array<[string, string]>) => onChange(Object.fromEntries(next))
  return (
    <>
      <div className="section-title">
        Headers
        <button onClick={() => update([...entries, [`X-Header-${entries.length + 1}`, '']])}>+ Thêm</button>
      </div>
      {entries.map(([key, val], i) => (
        <div className="row" key={i}>
          <TextInput
            label="Tên"
            value={key}
            onChange={(k) => update(entries.map((e, j): [string, string] => (j === i ? [k ?? '', e[1]] : e)))}
          />
          <TextInput
            label="Giá trị"
            value={val}
            placeholder="Bearer {{secret:API_TOKEN}}"
            onChange={(v) => update(entries.map((e, j): [string, string] => (j === i ? [e[0], v ?? ''] : e)))}
          />
          <button className="ghost danger" onClick={() => update(entries.filter((_, j) => j !== i))}>
            Xoá
          </button>
        </div>
      ))}
    </>
  )
}

export function SessionForm({ value, onChange, secrets, pick }: SessionFormProps) {
  const [copied, setCopied] = useState<string | null>(null)
  const copy = (name: string) => {
    const ref = secretRef(name)
    void navigator.clipboard?.writeText(ref).then(() => setCopied(name))
  }

  return (
    <>
      <div className="section-title">Đăng nhập / Session</div>
      <Checkbox
        label="Dùng session (login, cookie, header)"
        checked={value !== null}
        onChange={(on) => onChange(on ? defaultSession() : null)}
      />
      {value && (
        <>
          <p className="muted">
            Giá trị có thể dùng <code>{'{{secret:NAME}}'}</code> — lấy từ biến môi trường <code>FLOW_SECRET_NAME</code>{' '}
            trên server, không lưu vào flow.
          </p>
          {secrets.length > 0 ? (
            <div className="chips">
              {secrets.map((name) => (
                <button key={name} className="chip" title="Copy placeholder" onClick={() => copy(name)}>
                  {copied === name ? 'Đã copy' : secretRef(name)}
                </button>
              ))}
            </div>
          ) : (
            <p className="muted">Server chưa khai báo secret nào.</p>
          )}
          <TextInput
            label="Login URL"
            value={value.login_url}
            nullable
            placeholder="https://site.com/login"
            hint="Mở trang này trong trình duyệt và chạy các thao tác bên dưới trước khi crawl"
            onChange={(login_url) => onChange({ ...value, login_url })}
          />
          <ActionsEditor
            title="Thao tác đăng nhập"
            actions={value.actions}
            pick={pick}
            validateValue={rawSecretWarning}
            onChange={(actions) => onChange({ ...value, actions })}
          />
          <SelectorInput
            label="Selector xác nhận đã đăng nhập"
            value={value.success_selector}
            pick={pick}
            onChange={(success_selector) => onChange({ ...value, success_selector })}
          />
          <div className="section-title">
            Cookies
            <button
              onClick={() =>
                onChange({ ...value, cookies: [...value.cookies, { name: '', value: '', domain: '', path: '/' }] })
              }
            >
              + Thêm
            </button>
          </div>
          {value.cookies.map((cookie, i) => (
            <CookieRow
              key={i}
              cookie={cookie}
              onChange={(c) => onChange({ ...value, cookies: value.cookies.map((x, j) => (j === i ? c : x)) })}
              onRemove={() => onChange({ ...value, cookies: value.cookies.filter((_, j) => j !== i) })}
            />
          ))}
          <HeadersEditor headers={value.headers} onChange={(headers) => onChange({ ...value, headers })} />
        </>
      )}
    </>
  )
}
