import { Suspense, lazy } from 'react'
import { NavLink, Outlet, RouterProvider, createBrowserRouter } from 'react-router-dom'
import { Bug, Database, Moon, Settings, Sun, Workflow } from 'lucide-react'
import { FeedbackProvider } from './components/ui/FeedbackProvider'
import { SkeletonRows } from './components/ui/Feedback'
import { ThemeContext, useTheme, useThemeState } from './lib/prefs'
import { FlowListPage } from './features/flows/FlowListPage'

const EditorPage = lazy(() => import('./features/editor/EditorPage').then((m) => ({ default: m.EditorPage })))
const DataPage = lazy(() => import('./features/data/DataPage').then((m) => ({ default: m.DataPage })))
const SettingsPage = lazy(() => import('./features/settings/SettingsPage').then((m) => ({ default: m.SettingsPage })))

function Loading() {
  return (
    <div className="page">
      <SkeletonRows rows={5} />
    </div>
  )
}

const NAV = [
  { to: '/', label: 'Flows', icon: Workflow, end: true },
  { to: '/data', label: 'Dữ liệu', icon: Database, end: false },
  { to: '/settings', label: 'Cài đặt', icon: Settings, end: false },
]

function Shell() {
  const [theme, setTheme] = useTheme()
  return (
    <>
      <header className="topbar">
        <NavLink to="/" className="brand">
          <span className="brand-mark">
            <Bug size={16} />
          </span>
          PCrawler
        </NavLink>
        <nav className="topnav">
          {NAV.map(({ to, label, icon: Icon, end }) => (
            <NavLink key={to} to={to} end={end} className={({ isActive }) => (isActive ? 'active' : '')}>
              <Icon size={15} />
              {label}
            </NavLink>
          ))}
        </nav>
        <div className="grow" />
        <button
          type="button"
          className="icon-btn"
          onClick={() => setTheme(theme === 'light' ? 'dark' : 'light')}
          title={theme === 'light' ? 'Chế độ tối' : 'Chế độ sáng'}
        >
          {theme === 'light' ? <Moon size={16} /> : <Sun size={16} />}
        </button>
      </header>
      <main className="app-main">
        <Suspense fallback={<Loading />}>
          <Outlet />
        </Suspense>
      </main>
    </>
  )
}

// Data router (not <BrowserRouter>) so the editor can use useBlocker for unsaved changes
const router = createBrowserRouter([
  {
    element: <Shell />,
    children: [
      { path: '/', element: <FlowListPage /> },
      { path: '/flows/:id', element: <EditorPage /> },
      { path: '/data', element: <DataPage /> },
      { path: '/settings', element: <SettingsPage /> },
    ],
  },
])

export default function App() {
  const themeState = useThemeState()
  return (
    <ThemeContext.Provider value={themeState}>
      <FeedbackProvider>
        <RouterProvider router={router} />
      </FeedbackProvider>
    </ThemeContext.Provider>
  )
}
