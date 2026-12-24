"""
Deterministic test site for end-to-end flow tests (run inside the compose network).

  /sitemap.xml          sitemap index -> /sitemap-products.xml (3 products + 1 blog URL)
  /list?page=N          product list (2 pages), "next" link on page 1
  /p/<n>                product detail with SKU, price "1.234.000 đ", colors "red, blue"
  /blog/1               page excluded by sitemap filter
  /site/...             small link graph for discover (depth 3)
  POST /api/items       echoes JSON body -> {"received": <body>, "ok": true}
  /flaky                503 twice, then 200 (per process)
  POST /hook            stores webhook payloads; GET /hook/log returns them; DELETE clears
  /login, /private      cookie-protected page (POST form user=demo&pass=secret)
"""

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HOOKS = []
FLAKY = {"n": 0}
PRODUCTS = {
    1: ("Áo thun", "1.234.000 đ", "red, blue", "yes"),
    2: ("Quần jean", "450.000 đ", "blue", "no"),
    3: ("Mũ", "abc", "", "yes"),  # bad price -> coercion test
}


def page(body: str) -> bytes:
    return f"<html><body>{body}</body></html>".encode()


class Handler(BaseHTTPRequestHandler):
    def _send(self, code=200, body=b"", ctype="text/html; charset=utf-8", headers=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

    def do_GET(self):
        url = urlparse(self.path)
        path, q = url.path, parse_qs(url.query)
        if path == "/robots.txt":
            return self._send(body=b"User-agent: *\nAllow: /\n", ctype="text/plain")
        if path == "/sitemap.xml":
            return self._send(body=b'<?xml version="1.0"?><sitemapindex><sitemap><loc>http://testsite:8000/sitemap-products.xml</loc></sitemap></sitemapindex>', ctype="application/xml")
        if path == "/sitemap-products.xml":
            locs = "".join(f"<url><loc>http://testsite:8000/p/{n}</loc></url>" for n in PRODUCTS)
            locs += "<url><loc>http://testsite:8000/blog/1</loc></url>"
            return self._send(body=f"<urlset>{locs}</urlset>".encode(), ctype="application/xml")
        if path == "/list":
            n = int(q.get("page", ["1"])[0])
            ids = [1, 2] if n == 1 else [3, 1]  # page 2 repeats product 1 -> dedupe test
            items = "".join(
                f'<div class="item"><a class="t" href="/p/{i}">{PRODUCTS[i][0]}</a>'
                f'<span class="price">{PRODUCTS[i][1]}</span><span class="colors">{PRODUCTS[i][2]}</span></div>'
                for i in ids
            )
            nxt = '<a class="next" href="/list?page=2">Next</a>' if n == 1 else ""
            return self._send(body=page(items + nxt))
        if path.startswith("/p/"):
            n = int(path.rsplit("/", 1)[1])
            name, price, colors, stock = PRODUCTS[n]
            return self._send(body=page(
                f"<h1>{name}</h1><table><tr><th>SKU</th><td>SKU-{n}</td></tr></table>"
                f'<span class="price">{price}</span><span class="stock">{stock}</span>'
                f'<span class="colors">{colors}</span><p>Liên hệ: sale{n}@shop.test</p>'
            ))
        if path == "/blog/1":
            return self._send(body=page("<h1>Blog</h1>"))
        if path.startswith("/site"):
            depth = path.count("/") - 1
            links = "".join(f'<a href="{path.rstrip("/")}/{c}">{c}</a>' for c in "ab") if depth < 3 else ""
            return self._send(body=page(f"<h1>{path}</h1>{links}<a href='http://other.test/'>ext</a>"))
        if path == "/flaky":
            FLAKY["n"] += 1
            if FLAKY["n"] % 3 != 0:
                return self._send(503, b"busy")
            return self._send(body=page("<h1>Flaky OK</h1>"))
        if path == "/flaky/reset":
            FLAKY["n"] = 0
            return self._send(body=b"ok")
        if path == "/hook/log":
            return self._send(body=json.dumps(HOOKS).encode(), ctype="application/json")
        if path == "/private":
            if "session=ok" in (self.headers.get("Cookie") or ""):
                return self._send(body=page('<h1>Secret area</h1><a href="/logout">Logout</a>'))
            return self._send(body=page("<h1>Please log in</h1>"))
        if path == "/login":
            return self._send(body=page(
                '<form method="post" action="/login"><input id="user" name="user">'
                '<input id="pass" name="pass" type="password"><button id="go">Go</button></form>'
            ))
        return self._send(404, b"not found")

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length)
        path = urlparse(self.path).path
        if path == "/api/items":
            body = json.loads(raw or b"{}")
            return self._send(body=json.dumps({"ok": True, "received": body}).encode(), ctype="application/json")
        if path == "/hook":
            HOOKS.append({"headers": {"x-token": self.headers.get("X-Token")}, "body": json.loads(raw)})
            return self._send(body=b"{}", ctype="application/json")
        if path == "/login":
            form = parse_qs(raw.decode())
            if form.get("user") == ["demo"] and form.get("pass") == ["secret"]:
                return self._send(303, b"", headers={"Location": "/private", "Set-Cookie": "session=ok; Path=/"})
            return self._send(401, page("bad login"))
        return self._send(404, b"not found")

    def do_DELETE(self):
        if urlparse(self.path).path == "/hook":
            HOOKS.clear()
            return self._send(body=b"{}")
        return self._send(404, b"")


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
