"""
Minimal PCrawler API client for Airflow DAGs (stdlib only, so it is testable
outside Airflow). Config via env/Airflow Variables:
  PCRAWLER_API_URL (default http://api:8000), PCRAWLER_API_KEY (optional)
"""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Optional

TERMINAL_STATUSES = ("completed", "completed_with_errors", "failed", "cancelled")


class PCrawlerError(RuntimeError):
    pass


class PCrawlerClient:
    def __init__(self, base_url: Optional[str] = None, api_key: Optional[str] = None, timeout: int = 60):
        self.base_url = (base_url or os.getenv("PCRAWLER_API_URL", "http://api:8000")).rstrip("/")
        self.api_key = api_key if api_key is not None else os.getenv("PCRAWLER_API_KEY", "")
        self.timeout = timeout

    def _request(self, method: str, path: str, body: Optional[dict] = None, params: Optional[dict] = None) -> bytes:
        url = f"{self.base_url}{path}"
        if params:
            url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        headers = {"Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        if self.api_key:
            headers["X-API-Key"] = self.api_key
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as e:
            raise PCrawlerError(f"{method} {path} -> HTTP {e.code}: {e.read()[:500].decode(errors='replace')}") from e

    def _json(self, method: str, path: str, body: Optional[dict] = None, params: Optional[dict] = None):
        return json.loads(self._request(method, path, body, params))

    # ------------------------------------------------------------- flows

    def run_flow(self, flow_id: int) -> str:
        return self._json("POST", f"/flows/{flow_id}/run")["execution_id"]

    def start_dynamic_crawl(self, **request) -> str:
        """POST /crawl/dynamic (table_name, url_pattern, ids, selectors, ...)."""
        return self._json("POST", "/crawl/dynamic", body=request)["execution_id"]

    def status(self, execution_id: str) -> dict:
        return self._json("GET", f"/crawl/status/{execution_id}")

    def wait(self, execution_id: str, timeout_s: int = 3600, poll_s: int = 10) -> dict:
        deadline = time.time() + timeout_s
        while True:
            status = self.status(execution_id)
            if status["status"] in TERMINAL_STATUSES:
                return status
            if time.time() > deadline:
                raise PCrawlerError(f"execution {execution_id} not finished after {timeout_s}s: {status['status']}")
            time.sleep(poll_s)

    # -------------------------------------------------------------- data

    def count_rows(self, table: str, execution_id: Optional[str] = None) -> int:
        return self._json("GET", f"/data/tables/{table}/rows",
                          params={"limit": 1, "execution_id": execution_id})["total"]

    def export(self, table: str, path: str, fmt: str = "csv", execution_id: Optional[str] = None) -> str:
        content = self._request("GET", f"/data/tables/{table}/export",
                                params={"format": fmt, "execution_id": execution_id})
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "wb") as f:
            f.write(content)
        return path
