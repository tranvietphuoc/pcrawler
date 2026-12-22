import { createContext, useContext, useEffect, useState } from 'react'
import type { PreviewLimits } from '../types/flow'
import { DEFAULT_PREVIEW_LIMITS } from './defaults'

export type Theme = 'light' | 'dark'

const THEME_KEY = 'pcrawler_theme'
const LIMITS_KEY = 'pcrawler_preview_limits'

export function loadTheme(): Theme {
  const saved = localStorage.getItem(THEME_KEY)
  if (saved === 'light' || saved === 'dark') return saved
  return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light'
}

/** Owns the theme state (call once, in App) and applies it to <html data-theme>. */
export function useThemeState(): [Theme, (t: Theme) => void] {
  const [theme, setTheme] = useState<Theme>(loadTheme)
  useEffect(() => {
    document.documentElement.dataset.theme = theme
    localStorage.setItem(THEME_KEY, theme)
  }, [theme])
  return [theme, setTheme]
}

export const ThemeContext = createContext<[Theme, (t: Theme) => void]>(['light', () => undefined])

export function useTheme(): [Theme, (t: Theme) => void] {
  return useContext(ThemeContext)
}

function isLimits(v: object): v is PreviewLimits {
  return ['max_start_urls', 'max_pages', 'max_follow', 'max_records'].every(
    (k) => typeof (v as Record<string, number>)[k] === 'number',
  )
}

export function loadPreviewLimits(): PreviewLimits {
  try {
    const parsed = JSON.parse(localStorage.getItem(LIMITS_KEY) ?? 'null') as object | null
    if (parsed && isLimits(parsed)) return parsed
  } catch {
    // corrupted value: fall back to defaults
  }
  return { ...DEFAULT_PREVIEW_LIMITS }
}

export function savePreviewLimits(limits: PreviewLimits): void {
  localStorage.setItem(LIMITS_KEY, JSON.stringify(limits))
}
