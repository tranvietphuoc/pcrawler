# PCrawler UI

React 19 + TypeScript (strict) + Vite + `@xyflow/react` app for building, previewing, running
and exporting crawler flows on top of the PCrawler API.

## Dev

```bash
npm install
npm run dev          # http://localhost:5173, proxies /api -> http://localhost:8000
```

- `VITE_API_TARGET` — backend URL for the dev proxy (default `http://localhost:8000`).
- `VITE_API_BASE` — API base path used by the browser (default `/api`). Set a full URL only if the
  API is served elsewhere (then configure `CORS_ORIGINS` on the backend).
- API key, theme and default preview limits live in **Cài đặt** (stored in localStorage).

## Build

```bash
npm run build        # tsc -b && vite build -> dist/
npm run lint         # oxlint
```

## Docker

`Dockerfile` builds the app and serves it with nginx (`nginx.conf`): SPA fallback to `index.html`,
`/api/*` proxied to `http://api:8000/` (prefix stripped, 180s timeout for slow previews).

```bash
docker compose up -d frontend   # http://localhost:8080
```

## Screens

- **Flows** — cards with schedule badge and last run status; create blank or from a template
  (`GET /flows/templates`), duplicate, export/import JSON, delete (with confirmation).
- **Editor**
  - Palette (searchable, grouped: Nguồn / Tải trang / Trích xuất / Xử lý dữ liệu / Đầu ra);
    drag-and-drop or click (auto-connects to the selected node when allowed).
  - Canvas: minimap, snap-to-grid, auto-layout (dagre), multi-select, double-click to rename,
    drop a connection on empty space to pick the next node type, validation errors on nodes.
  - Inspector: per-node forms (Cấu hình) and preview stats/sample (Dữ liệu); flow settings
    (general, schedule, login session, notifications) when nothing is selected.
  - Bottom panel (resizable): Preview table (column toggle, JSON view, copy JSON/CSV), logs,
    errors (click to jump to the node), run history with per-run CSV/XLSX export.
  - Shortcuts: `Ctrl+S` save, `Ctrl+Enter` preview, `Ctrl+Z` / `Ctrl+Shift+Z` undo/redo,
    `Ctrl+C` / `Ctrl+V` / `Ctrl+D` copy/paste/duplicate, `Delete` remove. Unsaved changes are
    guarded on navigation and tab close.
- **Dữ liệu** — table browser with search, execution filter, column visibility, pagination,
  CSV / Excel export.
- **Save node schema** — `auto` (new fields become TEXT columns), `strict` (only declared typed
  columns), `hybrid` (declared typed columns + everything else in JSON `_extra`). Columns can be
  inferred from the last preview.

## Layout

```
src/
  api/client.ts            fetch wrapper (X-API-Key, 422 issues, file downloads)
  types/flow.ts            mirror of app/flow/schema.py — keep in sync
  lib/                     defaults & node metadata, graph helpers, dagre layout, prefs, cron, selector
  components/ui/           Button, Badge, Dialog, Tabs, Section, form controls, toasts/confirm
  components/DataTable.tsx shared grid + column toggle
  features/flows|editor|data|settings
```

The selector picker renders `/flows/render` HTML in a sandboxed iframe (`allow-same-origin`, no
scripts), so page JavaScript never runs in the UI.
