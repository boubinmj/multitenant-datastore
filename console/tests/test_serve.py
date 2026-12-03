"""ID-10: the console's local server serves the page and proxies /api to the edge API."""

import http.server
import importlib.util
import json
import pathlib
import threading
import urllib.error
import urllib.request

import pytest

SERVE = pathlib.Path(__file__).resolve().parents[1] / "serve.py"


def _load_serve():
    spec = importlib.util.spec_from_file_location("console_serve", SERVE)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _start(server):
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_address[1]}"


@pytest.fixture()
def servers():
    seen = {}

    class Upstream(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            seen["path"] = self.path
            seen["auth"] = self.headers.get("Authorization")
            seen["cookie"] = self.headers.get("Cookie")
            seen["body"] = self.rfile.read(int(self.headers.get("Content-Length") or 0))
            data = json.dumps({"error": {"code": "NOT_IMPLEMENTED", "message": "m", "request_id": "r"}}).encode()
            self.send_response(501)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    upstream = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    serve = _load_serve()
    serve.API = _start(upstream) + "/dev/"
    serve.Handler.log_message = lambda *a: None
    console = http.server.ThreadingHTTPServer(("127.0.0.1", 0), serve.Handler)
    yield _start(console), seen
    console.shutdown()
    upstream.shutdown()


def test_proxy_forwards_auth_body_and_error(servers):
    base, seen = servers
    req = urllib.request.Request(
        base + "/api/v1/admin/tenants", data=b'{"tenant_id":"acme"}', method="POST",
        headers={"Authorization": "Bearer abc", "Content-Type": "application/json", "Cookie": "secret=1"},
    )
    with pytest.raises(urllib.error.HTTPError) as e:
        urllib.request.urlopen(req)
    assert e.value.code == 501
    assert json.loads(e.value.read())["error"]["code"] == "NOT_IMPLEMENTED"
    assert seen["path"] == "/dev/v1/admin/tenants"
    assert seen["auth"] == "Bearer abc"
    assert seen["body"] == b'{"tenant_id":"acme"}'
    assert seen["cookie"] is None  # only Authorization / Content-Type are forwarded


def test_callback_serves_the_page(servers):
    base, _ = servers
    html = urllib.request.urlopen(base + "/callback?code=x&state=y").read().decode()
    assert "<title>MTDS Admin Console</title>" in html
