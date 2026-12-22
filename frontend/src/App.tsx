import { Suspense, lazy, useState } from 'react'
import { BrowserRouter, Link, Route, Routes } from 'react-router-dom'
import { API_KEY_STORAGE } from './api/client'
const FlowEditorPage = lazy(() =>
  import('./pages/FlowEditorPage').then((m) => ({ default: m.FlowEditorPage })),
)
import { FlowListPage } from './pages/FlowListPage'
import './App.css'

function SettingsDialog({ onClose }: { onClose: () => void }) {
  const [key, setKey] = useState(localStorage.getItem(API_KEY_STORAGE) ?? '')
  const save = () => {
    if (key.trim()) localStorage.setItem(API_KEY_STORAGE, key.trim())
    else localStorage.removeItem(API_KEY_STORAGE)
    onClose()
  }
  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal small" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <strong>Cài đặt</strong>
        </div>
        <label className="field">
          <span className="field-label">API key (X-API-Key)</span>
          <input type="password" value={key} onChange={(e) => setKey(e.target.value)} />
          <span className="field-hint">Lưu trong localStorage của trình duyệt. Để trống nếu API không bật xác thực.</span>
        </label>
        <div className="row right">
          <button onClick={onClose}>Huỷ</button>
          <button className="primary" onClick={save}>
            Lưu
          </button>
        </div>
      </div>
    </div>
  )
}

export default function App() {
  const [settingsOpen, setSettingsOpen] = useState(false)
  return (
    <BrowserRouter>
      <header className="app-header">
        <Link to="/" className="brand">
          PCrawler
        </Link>
        <div className="spacer" />
        <button className="ghost" onClick={() => setSettingsOpen(true)}>
          Cài đặt
        </button>
      </header>
      <main className="app-main">
        <Routes>
          <Route path="/" element={<FlowListPage />} />
          <Route
            path="/flows/:id"
            element={
              <Suspense fallback={<div className="page muted">Đang tải editor…</div>}>
                <FlowEditorPage />
              </Suspense>
            }
          />
        </Routes>
      </main>
      {settingsOpen && <SettingsDialog onClose={() => setSettingsOpen(false)} />}
    </BrowserRouter>
  )
}
