// CSS selector generation for the visual picker. Works on any Document
// (the picker runs it against the sandboxed iframe's document).

const UNSTABLE_CLASS = /(^|[-_])(active|hover|focus|selected|open|show|hidden|visible|current)$|\d{3,}|^(css|sc|jsx|emotion|svelte)-|^[a-z0-9]{6,}$/i

function escapeIdent(value: string): string {
  return CSS.escape(value)
}

function stableClasses(el: Element): string[] {
  return Array.from(el.classList)
    .filter((c) => c.length <= 30 && !UNSTABLE_CLASS.test(c))
    .slice(0, 2)
}

function hasStableId(el: Element): boolean {
  const id = el.id
  if (!id || /\d{3,}/.test(id) || id.length > 40) return false
  return el.ownerDocument.querySelectorAll(`#${escapeIdent(id)}`).length === 1
}

function segmentFor(el: Element, withNth: boolean): string {
  const tag = el.tagName.toLowerCase()
  const classes = stableClasses(el)
  let seg = tag + classes.map((c) => `.${escapeIdent(c)}`).join('')
  if (withNth && el.parentElement) {
    const sameTag = Array.from(el.parentElement.children).filter((s) => s.tagName === el.tagName)
    const ambiguous = sameTag.filter((s) => s !== el && s.matches(seg)).length > 0
    if (ambiguous) seg += `:nth-of-type(${sameTag.indexOf(el) + 1})`
  }
  return seg
}

/** All elements matching `selector` inside `scope` (scope excluded). */
export function queryAll(scope: ParentNode, selector: string): Element[] {
  try {
    return Array.from(scope.querySelectorAll(selector))
  } catch {
    return []
  }
}

/**
 * Build a selector for `el`. If `scope` is given, the selector is relative to it
 * (used for fields inside an extract item).
 */
export function buildSelector(el: Element, scope: Element | null): string {
  const parts: string[] = []
  let cur: Element | null = el
  const stopAt = scope ?? el.ownerDocument.documentElement

  while (cur && cur !== stopAt) {
    if (!scope && hasStableId(cur)) {
      parts.unshift(`#${escapeIdent(cur.id)}`)
      break
    }
    parts.unshift(segmentFor(cur, true))
    cur = cur.parentElement
  }
  if (parts.length === 0) return el.tagName.toLowerCase()

  // Prefer the shortest descendant-suffix that still uniquely identifies `el`.
  const root: ParentNode = scope ?? el.ownerDocument
  for (let i = parts.length - 1; i >= 0; i -= 1) {
    const candidate = parts.slice(i).join(' ')
    const matches = queryAll(root, candidate)
    if (matches.length === 1 && matches[0] === el) return candidate
  }
  return parts.join(' > ')
}

/** Drop positional pseudo-classes so the selector matches all similar elements. */
export function generalize(selector: string): string {
  return selector.replace(/:nth-of-type\(\d+\)/g, '')
}

export function countMatches(doc: Document, selector: string, scopeSelector: string | null): number {
  if (!selector) return 0
  if (!scopeSelector) return queryAll(doc, selector).length
  return queryAll(doc, scopeSelector).reduce((sum, item) => sum + queryAll(item, selector).length, 0)
}

export function injectBase(html: string, baseUrl: string): string {
  const base = `<base href="${baseUrl.replace(/"/g, '&quot;')}">`
  if (/<head[^>]*>/i.test(html)) return html.replace(/<head[^>]*>/i, (m) => `${m}${base}`)
  return `${base}${html}`
}
