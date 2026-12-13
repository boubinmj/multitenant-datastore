"""Local server for the admin console (ID-10): static files + /api proxy.

    python console/serve.py          ->  http://localhost:5173

/api/<path> is forwarded to the edge API so the browser stays same-origin (no CORS
changes needed on API Gateway). Only Authorization and Content-Type are forwarded.
"""

import http.server
import os
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
API = os.getenv("MTDS_API_URL", "https://ilgwxqjlw1.execute-api.us-east-2.amazonaws.com/dev/").rstrip("/") + "/"
PORT = int(os.getenv("PORT", "5173"))
FORWARD_HEADERS = ("authorization", "content-type")


class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=ROOT, **kwargs)

    def _proxy(self):
        url = API + self.path[len("/api/"):]
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else None
        headers = {k: v for k, v in self.headers.items() if k.lower() in FORWARD_HEADERS}
        req = urllib.request.Request(url, data=body, method=self.command, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                status, resp_headers, data = resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as err:
            status, resp_headers, data = err.code, err.headers, err.read()
        except urllib.error.URLError as err:
            status, resp_headers = 502, {}
            data = ('{"error": {"code": "PROXY_ERROR", "message": "%s"}}' % str(err.reason).replace('"', "'")).encode()
        self.send_response(status)
        self.send_header("Content-Type", resp_headers.get("Content-Type", "application/json"))
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/api/"):
            return self._proxy()
        if self.path.split("?")[0] in ("/", "/callback"):
            self.path = "/index.html"
        return super().do_GET()

    def do_POST(self):
        if self.path.startswith("/api/"):
            return self._proxy()
        self.send_error(404)

    def do_DELETE(self):
        self.do_POST()


if __name__ == "__main__":
    print(f"Admin console: http://localhost:{PORT}   (API: {API})")
    http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
