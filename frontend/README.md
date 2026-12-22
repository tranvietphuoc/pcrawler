# PCrawler Flow Editor

React + TypeScript + Vite + `@xyflow/react` UI for building crawler flows
(start → fetch → paginate → extract → follow → save) on top of the PCrawler API.

## Dev

```bash
npm install
npm run dev          # http://localhost:5173, proxies /api -> http://localhost:8000
```

- `VITE_API_TARGET` — backend URL for the dev proxy (default `http://localhost:8000`).
- `VITE_API_BASE` — API base path used by the browser (default `/api`). Set it to a full URL
  only if the API is served elsewhere (then configure `CORS_ORIGINS` on the backend).
- API key: “Cài đặt” in the header stores `X-API-Key` in localStorage (`pcrawler_api_key`).

## Build

```bash
npm run build        # tsc -b && vite build -> dist/
npm run lint         # oxlint
```

## Docker

`Dockerfile` builds the app and serves it with nginx (`nginx.conf`): SPA fallback to
`index.html`, and `/api/*` proxied to `http://api:8000/` (prefix stripped, 180s read
timeout for slow previews). In docker compose the service is named `frontend`:

```bash
docker compose up -d frontend   # http://localhost:8080 (8080 -> 80)
```

## Features

- Flow canvas, per-node config forms, visual selector picker, preview drawer, run history.
- Schedule (cron, timezone from `GET /flows/meta`) in the flow settings panel.
- JSON/XHR: fetch `capture_json_url_contains` (browser), extract `item_path`, field kind `json`.

## Notes

- `src/types/flow.ts` mirrors `app/flow/schema.py`; keep them in sync.
- The selector picker renders `/flows/render` HTML in a sandboxed iframe
  (`allow-same-origin`, no scripts), so page JavaScript never runs in the UI.
