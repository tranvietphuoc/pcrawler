import { useCallback, useEffect, useRef, useState } from 'react'
import { Check, RefreshCw } from 'lucide-react'
import { api, attempt } from '../../api/client'
import { Badge } from '../../components/ui/Badge'
import { Button } from '../../components/ui/Button'
import { Callout } from '../../components/ui/Feedback'
import { Dialog } from '../../components/ui/Dialog'
import { Segmented } from '../../components/ui/form'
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
    <Dialog
      size="xl"
      onClose={onClose}
      title={
        <>
          Chọn phần tử: {request.title}
          {request.scopeSelector && <span className="muted small"> · trong item {request.scopeSelector}</span>}
        </>
      }
      footer={
        <div className="picker-footer">
          <input
            className="input mono grow"
            value={selector}
            placeholder="selector"
            onChange={(e) => {
              setSimilar(false)
              setRawSelector(e.target.value)
            }}
          />
          <label className="check">
            <input type="checkbox" checked={similar} onChange={(e) => setSimilar(e.target.checked)} />
            Chọn tất cả tương tự
          </label>
          <Badge tone={count > 0 ? 'success' : 'neutral'}>{count} khớp</Badge>
          <Button
            variant="primary"
            icon={Check}
            disabled={!selector}
            onClick={() => {
              request.onPick(selector)
              onClose()
            }}
          >
            Dùng selector
          </Button>
        </div>
      }
    >
      <div className="picker-bar">
        <input
          className="input grow"
          value={url}
          placeholder="https://..."
          onChange={(e) => setUrl(e.target.value)}
          onKeyDown={(e) => e.key === 'Enter' && void load()}
        />
        <Segmented
          value={render}
          options={['browser', 'static'] as const}
          format={(r) => (r === 'browser' ? 'Trình duyệt' : 'HTTP tĩnh')}
          onChange={setRender}
        />
        <Button variant="primary" icon={RefreshCw} loading={loading} disabled={!url} onClick={() => void load()}>
          Tải trang
        </Button>
      </div>
      {error && <Callout tone="danger">{error}</Callout>}
      {warning && <Callout tone="warning">{warning}</Callout>}
      <div className="picker-frame">
        {srcDoc ? (
          <iframe ref={iframeRef} title="page" sandbox="allow-same-origin" srcDoc={srcDoc} onLoad={onFrameLoad} />
        ) : (
          <div className="picker-placeholder">Nhập URL và bấm “Tải trang”, rồi click vào phần tử cần chọn.</div>
        )}
      </div>
    </Dialog>
  )
}
