// Thin client for both services. Paths go through the nginx prefixes /api/control and /api/data.
const CONTROL = "/api/control";
const DATA = "/api/data";

// Demo producer and operator secrets are synthetic and published in backend/data/fixtures/principals.json.
export const DEMO_PRINCIPALS = {
  "vehicle-gateway": { kind: "producer", secret: "demo-vg-secret-93", label: "Vehicle gateway (telemetry)" },
  "ops-control-center": { kind: "producer", secret: "demo-ops-secret-93", label: "Operations control centre (trusted)" },
  "maintenance-cmms": { kind: "producer", secret: "demo-cmms-secret-93", label: "Maintenance CMMS" },
  "rogue-feed": { kind: "producer", secret: "demo-rogue-secret-93", label: "Rogue feed (not authorised for trusted types)" },
  "ops-admin": { kind: "operator", secret: "demo-admin-secret-93", label: "Operator (replay, config, dead letters)" },
};

async function call(base, path, { method = "GET", token, body } = {}) {
  const headers = { Accept: "application/json" };
  if (token) headers.Authorization = `Bearer ${token}`;
  if (body !== undefined) headers["Content-Type"] = "application/json";
  try {
    const response = await fetch(`${base}${path}`, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await response.text();
    let data = null;
    try { data = text ? JSON.parse(text) : null; } catch { data = text; }
    return { ok: response.ok, status: response.status, data };
  } catch (error) {
    return { ok: false, status: 0, data: { detail: `network error: ${error.message}` } };
  }
}

export async function login(principalId) {
  const demo = DEMO_PRINCIPALS[principalId];
  return call(CONTROL, "/v1/auth/token", { method: "POST", body: { principal_id: principalId, secret: demo.secret } });
}

export const control = {
  schemas: () => call(CONTROL, "/v1/schemas"),
  consumers: () => call(CONTROL, "/v1/consumers"),
  config: () => call(CONTROL, "/v1/config"),
  setConfig: (token, key, value) => call(CONTROL, `/v1/config/${key}`, { method: "PUT", token, body: { value } }),
  principals: (token) => call(CONTROL, "/v1/principals", { token }),
  revoke: (token, id, reason) => call(CONTROL, `/v1/principals/${id}/revoke`, { method: "POST", token, body: { reason } }),
  reinstate: (token, id) => call(CONTROL, `/v1/principals/${id}/reinstate`, { method: "POST", token }),
  deadLetters: (token) => call(CONTROL, "/v1/dead-letters?limit=100", { token }),
  gateDecisions: (token) => call(CONTROL, "/v1/gate-decisions?limit=100", { token }),
  replay: (token, consumer, offset) => call(CONTROL, "/v1/replays", { method: "POST", token, body: { consumer, offset } }),
  reconcile: (token) => call(CONTROL, "/v1/reconcile", { method: "POST", token }),
  rebuild: (token) => call(CONTROL, "/v1/projections/rebuild", { method: "POST", token }),
  openapi: () => call(CONTROL, "/openapi.json"),
};

export const data = {
  publish: (token, event) => call(DATA, "/v1/events", { method: "POST", token, body: event }),
  event: (eventId) => call(DATA, `/v1/events/${encodeURIComponent(eventId)}`),
  events: () => call(DATA, "/v1/events?limit=60"),
  projections: (routeId) => call(DATA, `/v1/live/projections${routeId ? `?route_id=${encodeURIComponent(routeId)}` : ""}`),
  status: () => call(DATA, "/v1/status"),
  ask: (body) => call(DATA, "/v1/ask", { method: "POST", body }),
  openapi: () => call(DATA, "/openapi.json"),
};
