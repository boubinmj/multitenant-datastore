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
    serve.CONFIG = {**serve.CONFIG, "cognitoDomain": "https://auth.example.test", "clientId": "console-abc"}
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


def test_config_js_uses_the_same_deployment(servers):
    base, _ = servers
    js = urllib.request.urlopen(base + "/config.js").read().decode()
    cfg = json.loads(js.split("=", 1)[1].rstrip().rstrip(";"))
    port = base.rsplit(":", 1)[1]
    assert cfg == {
        "cognitoDomain": "https://auth.example.test",
        "clientId": "console-abc",
        "redirectUri": f"http://localhost:{port}/callback",
        "apiBase": "/api/",
    }


# ---- deployment settings: API URL, Cognito domain and client id travel together ----

STACK = {"apiUrl": "https://abc.execute-api.us-east-2.amazonaws.com/dev",
         "cognitoDomain": "https://mtds-auth-1.auth.us-east-2.amazoncognito.com/", "clientId": "c1"}
ENV = {"MTDS_API_URL": STACK["apiUrl"], "MTDS_COGNITO_DOMAIN": STACK["cognitoDomain"],
       "MTDS_CONSOLE_CLIENT_ID": "c1"}


def _without_source(cfg):
    return {k: v for k, v in cfg.items() if k != "source"}


def test_config_defaults_to_shared_deployment(tmp_path):
    serve = _load_serve()
    cfg = serve.load_config(env={}, path=tmp_path / "missing.json")
    assert _without_source(cfg) == serve.DEFAULTS


def test_config_from_local_file(tmp_path):
    serve = _load_serve()
    path = tmp_path / "config.local.json"
    path.write_text(json.dumps(STACK))
    cfg = serve.load_config(env={}, path=path)
    assert _without_source(cfg) == {"apiUrl": STACK["apiUrl"] + "/",
                                    "cognitoDomain": STACK["cognitoDomain"].rstrip("/"), "clientId": "c1"}


def test_env_overrides_file_as_a_whole(tmp_path):
    serve = _load_serve()
    path = tmp_path / "config.local.json"
    path.write_text(json.dumps({"apiUrl": "https://other/", "cognitoDomain": "https://other-auth", "clientId": "x"}))
    cfg = serve.load_config(env=ENV, path=path)
    assert cfg["apiUrl"] == STACK["apiUrl"] + "/"
    assert cfg["clientId"] == "c1"


@pytest.mark.parametrize("drop", ["MTDS_COGNITO_DOMAIN", "MTDS_CONSOLE_CLIENT_ID"])
def test_api_url_alone_is_refused(tmp_path, drop):
    # Pointing the proxy at another stack while the browser signs in to the default pool
    # is the mismatch this guards against.
    serve = _load_serve()
    env = {k: v for k, v in ENV.items() if k != drop}
    with pytest.raises(serve.ConfigError, match=f"missing {drop}.*set all three"):
        serve.load_config(env=env, path=tmp_path / "missing.json")


def test_partial_local_file_is_refused(tmp_path):
    serve = _load_serve()
    path = tmp_path / "config.local.json"
    path.write_text(json.dumps({"apiUrl": STACK["apiUrl"]}))
    with pytest.raises(serve.ConfigError, match="cognitoDomain, clientId"):
        serve.load_config(env={}, path=path)


def test_config_from_stack_outputs():
    serve = _load_serve()
    outputs = [{"OutputKey": "ApiUrl", "OutputValue": "https://a/dev/"},
               {"OutputKey": "HostedUiBaseUrl", "OutputValue": "https://auth"},
               {"OutputKey": "ConsoleClientId", "OutputValue": "cc"},
               {"OutputKey": "SdkClientId", "OutputValue": "sdk"}]
    assert serve.config_from_stack_outputs(outputs) == {"apiUrl": "https://a/dev/",
                                                        "cognitoDomain": "https://auth", "clientId": "cc"}
