// MTDS admin console (ID-10). Plain JS, no build step.
// Login: Cognito hosted UI, authorization code + PKCE. API calls go through /api (serve.py).
const C = window.MTDS_CONFIG;
const $ = (sel) => document.querySelector(sel);

// Shown only when the Tenant API (CP-04) is not connected and the operator opts in.
const SAMPLE = [
  { tenant_id: "tenant-a", status: "ACTIVE", owner_task: "worker-1/7f3a", schema_ver: 3, lag_ms: 42,
    quota: { requests_per_sec: 2 }, created_at: "2026-12-01T18:02:00Z" },
  { tenant_id: "tenant-b", status: "ACTIVE", owner_task: "worker-2/19bc", schema_ver: 3, lag_ms: 15,
    quota: { requests_per_sec: 20 }, created_at: "2026-12-02T15:31:00Z" },
  { tenant_id: "tenant-c", status: "SUSPENDED", owner_task: "worker-1/7f3a", schema_ver: 2, lag_ms: null,
    quota: { requests_per_sec: 10 }, created_at: "2026-11-28T09:10:00Z" },
];
let sample = null;

// ---- auth (PKCE) -----------------------------------------------------------

function b64url(bytes) {
  return btoa(String.fromCharCode(...new Uint8Array(bytes)))
    .replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}
function randomString(n = 64) {
  const a = new Uint8Array(n);
  crypto.getRandomValues(a);
  return b64url(a).slice(0, n);
}
function decodeJwt(token) {
  const p = token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
  return JSON.parse(atob(p.padEnd(p.length + ((4 - (p.length % 4)) % 4), "=")));
}
function store(key, value) {
  try { value === null ? sessionStorage.removeItem(key) : sessionStorage.setItem(key, value); } catch (_) {}
}
function load(key) {
  try { return sessionStorage.getItem(key); } catch (_) { return null; }
}
function tokens() {
  const t = JSON.parse(load("tokens") || "null");
  return t && t.exp * 1000 > Date.now() + 10000 ? t : null;
}

async function login() {
  const verifier = randomString(64);
  const state = randomString(16);
  store("pkce_verifier", verifier);
  store("oauth_state", state);
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier));
  const q = new URLSearchParams({
    response_type: "code",
    client_id: C.clientId,
    redirect_uri: C.redirectUri,
    scope: "openid email profile",
    state,
    code_challenge_method: "S256",
    code_challenge: b64url(digest),
  });
  location.assign(`${C.cognitoDomain}/oauth2/authorize?${q}`);
}

async function handleCallback() {
  const p = new URLSearchParams(location.search);
  if (!p.get("code")) return;
  history.replaceState({}, "", "/");
  if (p.get("state") !== load("oauth_state")) throw new Error("Sign-in state mismatch; please try again.");
  const r = await fetch(`${C.cognitoDomain}/oauth2/token`, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({
      grant_type: "authorization_code",
      client_id: C.clientId,
      code: p.get("code"),
      redirect_uri: C.redirectUri,
      code_verifier: load("pkce_verifier") || "",
    }),
  });
  if (!r.ok) throw new Error(`Token exchange failed (${r.status})`);
  const t = await r.json();
  store("tokens", JSON.stringify({ access: t.access_token, id: t.id_token, exp: decodeJwt(t.access_token).exp }));
  store("pkce_verifier", null);
  store("oauth_state", null);
}

function logout() {
  store("tokens", null);
  location.assign("/");
}

// ---- API ---------------------------------------------------------------------

async function api(method, path, body) {
  const t = tokens();
  if (!t) { logout(); throw new Error("Session expired"); }
  const headers = { Authorization: `Bearer ${t.access}` };
  if (body) headers["Content-Type"] = "application/json";
  const r = await fetch(C.apiBase + path, { method, headers, body: body ? JSON.stringify(body) : undefined });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const e = data.error || {};
    const err = new Error(e.message || `HTTP ${r.status}`);
    Object.assign(err, { status: r.status, code: e.code, requestId: e.request_id });
    throw err;
  }
  return data;
}

// ---- UI ----------------------------------------------------------------------

function showError(e) {
  const el = $("#error");
  if (!e) { el.hidden = true; return; }
  el.textContent = `${e.code || "ERROR"}: ${e.message}` + (e.requestId ? `  (request_id ${e.requestId})` : "");
  el.hidden = false;
}

function banner(text, { sampleStyle = false, button = null } = {}) {
  const el = $("#banner");
  el.replaceChildren();
  if (!text) { el.hidden = true; return; }
  el.className = "banner" + (sampleStyle ? " sample" : "");
  const span = document.createElement("span");
  span.textContent = text;
  el.append(span);
  if (button) el.append(button);
  el.hidden = false;
}

function cell(text, cls) {
  const td = document.createElement("td");
  if (cls) td.className = cls;
  td.textContent = text;
  return td;
}

function actionButton(label, kind, id, danger = false) {
  const b = document.createElement("button");
  b.textContent = label;
  if (danger) b.className = "danger";
  b.addEventListener("click", () => act(kind, id));
  return b;
}

// While any tenant is mid-transition, refresh every few seconds so PROVISIONING -> ACTIVE
// shows up without clicking Refresh.
const IN_FLIGHT = new Set(["PROVISIONING", "DELETING"]);
const AUTO_REFRESH_MS = 3000;
let autoTimer = null;

function scheduleAutoRefresh(tenants) {
  clearTimeout(autoTimer);
  autoTimer = null;
  if (tenants.some((t) => IN_FLIGHT.has(t.status))) autoTimer = setTimeout(refresh, AUTO_REFRESH_MS);
}

function render(tenants) {
  scheduleAutoRefresh(tenants);
  const rows = $("#rows");
  rows.replaceChildren();
  $("#empty").hidden = tenants.length > 0;
  for (const t of tenants) {
    const tr = document.createElement("tr");
    tr.append(cell(t.tenant_id, "mono"));
    const status = document.createElement("td");
    const badge = document.createElement("span");
    badge.className = `badge ${t.status}`;
    badge.textContent = t.status;
    status.append(badge);
    tr.append(status);
    tr.append(cell(t.owner_task || "—", "mono"));
    tr.append(cell(t.schema_ver ?? "—"));
    tr.append(cell(t.lag_ms == null ? "—" : `${t.lag_ms} ms`));
    tr.append(cell(t.quota?.requests_per_sec ? `${t.quota.requests_per_sec} rps` : "—"));
    tr.append(cell(t.created_at ? new Date(t.created_at).toLocaleString() : "—"));
    const actions = document.createElement("td");
    actions.className = "actions";
    if (t.status === "ACTIVE") actions.append(actionButton("Suspend", "suspend", t.tenant_id));
    if (t.status === "SUSPENDED") actions.append(actionButton("Resume", "resume", t.tenant_id));
    if (t.status === "ACTIVE" || t.status === "SUSPENDED") actions.append(actionButton("Delete", "delete", t.tenant_id, true));
    tr.append(actions);
    rows.append(tr);
  }
}

function notConnected() {
  const b = document.createElement("button");
  b.textContent = "Preview with sample data";
  b.addEventListener("click", () => { sample = structuredClone(SAMPLE); refresh(); });
  banner("Tenant API (CP-04) isn't connected yet: admin routes return 501 NOT_IMPLEMENTED.", { button: b });
  render([]);
}

// The tenant API returns one page at a time (limit max 100) plus next_cursor; null on the last
// page. Follow it to get the whole list. MAX_PAGES stops a runaway loop on a bad cursor.
const PAGE_SIZE = 100;
const MAX_PAGES = 100;

async function fetchAllTenants() {
  const all = [];
  let cursor = null;
  for (let page = 0; page < MAX_PAGES; page++) {
    const q = new URLSearchParams({ limit: String(PAGE_SIZE) });
    if (cursor) q.set("cursor", cursor);
    const data = await api("GET", `v1/admin/tenants?${q}`);
    all.push(...(data.tenants || []));
    cursor = data.next_cursor;
    if (!cursor) return { tenants: sortById(all), truncated: false };
  }
  return { tenants: sortById(all), truncated: true };
}

function sortById(tenants) {
  // Pages come back in DynamoDB scan order, so sort the full list here.
  return tenants.sort((a, b) => (a.tenant_id < b.tenant_id ? -1 : a.tenant_id > b.tenant_id ? 1 : 0));
}

async function refresh() {
  showError(null);
  if (sample) {
    banner("SAMPLE DATA: not real tenants. Actions only change this preview.", { sampleStyle: true });
    return render(sample);
  }
  try {
    const { tenants, truncated } = await fetchAllTenants();
    banner(truncated ? `Showing the first ${PAGE_SIZE * MAX_PAGES} tenants only.` : null);
    render(tenants);
  } catch (e) {
    if (e.status === 501) notConnected();
    else showError(e);
  }
}

async function act(kind, id) {
  if (kind === "delete" && !confirm(`Delete tenant ${id}? Its database will be removed.`)) return;
  if (sample) {
    const t = sample.find((x) => x.tenant_id === id);
    if (kind === "suspend") t.status = "SUSPENDED";
    if (kind === "resume") t.status = "ACTIVE";
    if (kind === "delete") sample = sample.filter((x) => x.tenant_id !== id);
    return refresh();
  }
  try {
    const path = `v1/admin/tenants/${encodeURIComponent(id)}`;
    if (kind === "delete") await api("DELETE", path);
    else await api("POST", `${path}/${kind}`);
    await refresh();
  } catch (e) { showError(e); }
}

async function create(ev) {
  ev.preventDefault();
  const f = new FormData(ev.target);
  const body = { tenant_id: f.get("tenant_id"), quota: { requests_per_sec: Number(f.get("rps")) } };
  if (sample) {
    sample.push({ ...body, status: "PROVISIONING", owner_task: null, schema_ver: null, lag_ms: null,
                  created_at: new Date().toISOString() });
    setTimeout(() => {
      const t = sample && sample.find((x) => x.tenant_id === body.tenant_id);
      if (t) Object.assign(t, { status: "ACTIVE", owner_task: "worker-2/19bc", schema_ver: 3, lag_ms: 0 });
      refresh();
    }, 1500);
    ev.target.reset();
    return refresh();
  }
  try {
    await api("POST", "v1/admin/tenants", body);
    ev.target.reset();
    await refresh();
  } catch (e) { showError(e); }
}

async function boot() {
  $("#login").addEventListener("click", login);
  $("#logout").addEventListener("click", logout);
  $("#refresh").addEventListener("click", refresh);
  $("#create").addEventListener("submit", create);
  try { await handleCallback(); } catch (e) { showError(e); }

  const t = tokens();
  if (!t) { $("#signed-out").hidden = false; return; }
  const claims = decodeJwt(t.access);
  const email = t.id ? decodeJwt(t.id).email : claims.username;
  $("#who").textContent = `${email} · ${claims.role || "no role"}`;
  $("#logout").hidden = false;
  if (claims.role !== "admin") {
    showError({ code: "FORBIDDEN", message: "This account is not an operator. Sign in with an admin account." });
    return;
  }
  $("#app").hidden = false;
  refresh();
}

boot();
