"""Local server for the admin console (ID-10): static files, /config.js and an /api proxy.

    python console/serve.py          ->  http://localhost:5173

/api/<path> is forwarded to the edge API so the browser stays same-origin (no CORS
changes needed on API Gateway). Only Authorization and Content-Type are forwarded.

Deployment settings. The API URL, the Cognito hosted-UI domain and the console app
client id belong to one EdgeStack, so they are always read together from one source:

1. Environment: MTDS_API_URL, MTDS_COGNITO_DOMAIN and MTDS_CONSOLE_CLIENT_ID. If any
   is set, all three must be.
2. Otherwise console/config.local.json (untracked), with keys apiUrl, cognitoDomain
   and clientId. Write it from your stack's outputs with
   `python console/serve.py --write-config [--stack EdgeStack]`.
3. Otherwise the shared dev deployment below.

The browser gets the same values from /config.js, so login and API calls always
target the same deployment.
"""

import argparse
import http.server
import json
import os
import subprocess
import sys
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.abspath(__file__))
LOCAL_CONFIG = os.path.join(ROOT, "config.local.json")
PORT = int(os.getenv("PORT", "5173"))
FORWARD_HEADERS = ("authorization", "content-type")

# The shared dev deployment (EdgeStack outputs ApiUrl, HostedUiBaseUrl, ConsoleClientId).
DEFAULTS = {
    "apiUrl": "https://ilgwxqjlw1.execute-api.us-east-2.amazonaws.com/dev/",
    "cognitoDomain": "https://mtds-auth-257656107916.auth.us-east-2.amazoncognito.com",
    "clientId": "2ogaaanbhush7hiicojk0rsbad",
}
ENV_VARS = {"apiUrl": "MTDS_API_URL", "cognitoDomain": "MTDS_COGNITO_DOMAIN", "clientId": "MTDS_CONSOLE_CLIENT_ID"}
STACK_OUTPUTS = {"apiUrl": "ApiUrl", "cognitoDomain": "HostedUiBaseUrl", "clientId": "ConsoleClientId"}


class ConfigError(Exception):
    pass


def _normalise(cfg, source, names=None):
    missing = [(names or {}).get(k, k) for k in DEFAULTS if not cfg.get(k)]
    if missing:
        raise ConfigError(f"{source} is missing {', '.join(missing)}; set all three deployment settings together")
    return {
        "apiUrl": cfg["apiUrl"].rstrip("/") + "/",
        "cognitoDomain": cfg["cognitoDomain"].rstrip("/"),
        "clientId": cfg["clientId"],
        "source": source,
    }


def load_config(env=None, path=LOCAL_CONFIG):
    """Return the deployment settings from exactly one source (see the module docstring)."""
    env = os.environ if env is None else env
    from_env = {k: env.get(v, "") for k, v in ENV_VARS.items()}
    if any(from_env.values()):
        return _normalise(from_env, "environment", ENV_VARS)
    if os.path.exists(path):
        try:
            with open(path) as f:
                data = json.load(f)
        except (OSError, ValueError) as err:
            raise ConfigError(f"cannot read {path}: {err}") from err
        return _normalise(data, path)
    return _normalise(DEFAULTS, "shared defaults")


def config_from_stack_outputs(outputs):
    """Map CloudFormation outputs ([{OutputKey, OutputValue}, ...]) to deployment settings."""
    by_key = {o["OutputKey"]: o["OutputValue"] for o in outputs}
    return {k: by_key.get(out, "") for k, out in STACK_OUTPUTS.items()}


def browser_config_js(cfg, port=PORT):
    """The script the page loads as /config.js. The console client is public (no secret)."""
    browser = {
        "cognitoDomain": cfg["cognitoDomain"],
        "clientId": cfg["clientId"],
        "redirectUri": f"http://localhost:{port}/callback",
        "apiBase": "/api/",
    }
    return f"window.MTDS_CONFIG = {json.dumps(browser, indent=2)};\n"


# Set from load_config() in main(); tests patch these directly.
CONFIG = _normalise(DEFAULTS, "shared defaults")
API = CONFIG["apiUrl"]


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

    def _config_js(self):
        data = browser_config_js(CONFIG, self.server.server_address[1]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/javascript; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/api/"):
            return self._proxy()
        if self.path.split("?")[0] == "/config.js":
            return self._config_js()
        if self.path.split("?")[0] in ("/", "/callback"):
            self.path = "/index.html"
        return super().do_GET()

    def do_POST(self):
        if self.path.startswith("/api/"):
            return self._proxy()
        self.send_error(404)

    def do_DELETE(self):
        self.do_POST()


def write_config(stack, path=LOCAL_CONFIG):
    out = subprocess.run(
        ["aws", "cloudformation", "describe-stacks", "--stack-name", stack,
         "--query", "Stacks[0].Outputs", "--output", "json"],
        check=True, capture_output=True, text=True,
    ).stdout
    cfg = _normalise(config_from_stack_outputs(json.loads(out)), f"stack {stack} outputs")
    cfg.pop("source")
    with open(path, "w") as f:
        json.dump(cfg, f, indent=2)
        f.write("\n")
    print(f"Wrote {path} from {stack}: API {cfg['apiUrl']}, login {cfg['cognitoDomain']}")


def main(argv=None):
    global CONFIG, API
    p = argparse.ArgumentParser(description="MTDS admin console server")
    p.add_argument("--write-config", action="store_true",
                   help="write console/config.local.json from the EdgeStack outputs, then exit")
    p.add_argument("--stack", default="EdgeStack", help="stack to read with --write-config")
    a = p.parse_args(argv)
    try:
        if a.write_config:
            return write_config(a.stack)
        CONFIG = load_config()
    except (ConfigError, subprocess.CalledProcessError) as err:
        sys.exit(f"error: {getattr(err, 'stderr', None) or err}")
    API = CONFIG["apiUrl"]
    print(f"Admin console: http://localhost:{PORT}")
    print(f"  API:   {API}\n  Login: {CONFIG['cognitoDomain']} (client {CONFIG['clientId']})\n  From:  {CONFIG['source']}")
    http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
