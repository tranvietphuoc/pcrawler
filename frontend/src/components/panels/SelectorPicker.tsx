import { useCallback, useEffect, useRef, useState } from 'react'
import { api, attempt } from '../../api/client'
import { buildSelector, countMatches, generalize, injectBase, queryAll } from '../../lib/selector'

export interface PickRequest {
  title: string
  initialUrl: string
  /** When set, the picked selector is made relative to the closest ancestor matching it. */
  scopeSelector: string | null
  onPick: (selector: string) => void
}

interface SelectorPickerProps {
  request: PickRequest
  onClose: () => void
}

const HOVER_CLASS = '__pc_hover'
const MATCH_CLASS = '__pc_match'
const PICKER_STYLE = `.${HOVER_CLASS}{outline:2px dashed #f59e0b!important;cursor:crosshair!important}
.${MATCH_CLASS}{outline:2px solid #22c55e!important;background:rgba(34,197,94,.12)!important}`

export function SelectorPicker({ request, onClose }: SelectorPickerProps) {
  const iframeRef = useRef<HTMLIFrameElement>(null)
  const [url, setUrl] = useState(request.initialUrl)
  const [render, setRender] = useState<'static' | 'browser'>('browser')
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [srcDoc, setSrcDoc] = useState<string | null>(null)
  const [rawSelector, setRawSelector] = useState('')
  const [similar, setSimilar] = useState(false)
  const [warning, setWarning] = useState<string | null>(null)
  const [count, setCount] = useState(0)

  const selector = similar ? generalize(rawSelector) : rawSelector

  const load = useCallback(async () => {
    if (!url) return
    setLoading(true)
    setError(null)
    const res = await attempt(api.render(url, render, 1000, []))
    setLoading(false)
    if (!res.ok) {
      setError(res.error)
      return
    }
    setSrcDoc(injectBase(res.value.html, res.value.final_url))
  }, [url, render])

  // Highlight current matches whenever the selector changes.
  useEffect(() => {
    const doc = iframeRef.current?.contentDocument
    if (!doc) return
    queryAll(doc, `.${MATCH_CLASS}`).forEach((el) => el.classList.remove(MATCH_CLASS))
    if (!selector) {
      setCount(0)
      return
    }
    const scopes = request.scopeSelector ? queryAll(doc, request.scopeSelector) : [doc.documentElement]
    scopes.forEach((scope) => queryAll(scope, selector).forEach((el) => el.classList.add(MATCH_CLASS)))
    setCount(countMatches(doc, selector, request.scopeSelector))
  }, [selector, srcDoc, request.scopeSelector])

  const onFrameLoad = () => {
    const doc = iframeRef.current?.contentDocument
    if (!doc) return
    const style = doc.createElement('style')
    style.textContent = PICKER_STYLE
    doc.head.appendChild(style)

    doc.addEventListener('mouseover', (ev) => {
      const target = ev.target
      if (target instanceof doc.defaultView!.Element) target.classList.add(HOVER_CLASS)
    })
    doc.addEventListener('mouseout', (ev) => {
      const target = ev.target
      if (target instanceof doc.defaultView!.Element) target.classList.remove(HOVER_CLASS)
    })
    doc.addEventListener(
      'click',
      (ev) => {
        ev.preventDefault()
        ev.stopPropagation()
        const target = ev.target
        if (!(target instanceof doc.defaultView!.Element)) return
        target.classList.remove(HOVER_CLASS)
        let scope: Element | null = null
        if (request.scopeSelector) {
          try {
            scope = target.closest(request.scopeSelector)
          } catch {
            scope = null
          }
          if (!scope) {
            setWarning(`Phần tử không nằm trong item "${request.scopeSelector}" — selector sẽ là tuyệt đối.`)
          } else {
            setWarning(null)
          }
        }
        setRawSelector(buildSelector(target, scope))
      },
      true,
    )
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal picker" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <strong>{request.title}</strong>
          {request.scopeSelector && <span className="muted"> (trong item: {request.scopeSelector})</span>}
          <button className="ghost" onClick={onClose}>
            ✕
          </button>
        </div>
        <div className="row">
          <input
            className="grow"
            value={url}
            placeholder="https://..."
            onChange={(e) => setUrl(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && void load()}
          />
          <select value={render} onChange={(e) => setRender(e.target.value === 'static' ? 'static' : 'browser')}>
            <option value="browser">browser</option>
            <option value="static">static</option>
          </select>
          <button onClick={() => void load()} disabled={loading || !url}>
            {loading ? 'Đang tải…' : 'Tải trang'}
          </button>
        </div>
        {error && <pre className="error">{error}</pre>}
        <div className="picker-frame">
          {srcDoc ? (
            <iframe
              ref={iframeRef}
              title="page"
              sandbox="allow-same-origin"
              srcDoc={srcDoc}
              onLoad={onFrameLoad}
            />
          ) : (
            <div className="muted center">Nhập URL và bấm “Tải trang”, rồi click vào phần tử cần chọn.</div>
          )}
        </div>
        {warning && <div className="warning">{warning}</div>}
        <div className="row">
          <input
            className="grow mono"
            value={selector}
            placeholder="selector"
            onChange={(e) => {
              setSimilar(false)
              setRawSelector(e.target.value)
            }}
          />
          <label className="check">
            <input type="checkbox" checked={similar} onChange={(e) => setSimilar(e.target.checked)} />
            chọn tất cả tương tự
          </label>
          <span className="badge">{count} khớp</span>
          <button
            className="primary"
            disabled={!selector}
            onClick={() => {
              request.onPick(selector)
              onClose()
            }}
          >
            Dùng selector
          </button>
        </div>
      </div>
    </div>
  )
}
