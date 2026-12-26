import React, { useEffect, useState } from "react";
import { control, login } from "../api.js";

// Operator page: replay from a checkpoint, reconcile, rebuild, stream policy and producer revocation.
export default function Replay() {
  const [token, setToken] = useState(null);
  const [consumers, setConsumers] = useState(null);
  const [config, setConfig] = useState({});
  const [principals, setPrincipals] = useState([]);
  const [consumer, setConsumer] = useState("projector");
  const [offset, setOffset] = useState(0);
  const [result, setResult] = useState(null);
  const [message, setMessage] = useState("");

  async function refresh(t = token) {
    const [c, cfg] = await Promise.all([control.consumers(), control.config()]);
    if (c.ok) setConsumers(c.data);
    if (cfg.ok) setConfig(cfg.data);
    if (t) {
      const p = await control.principals(t);
      if (p.ok) setPrincipals(p.data);
    }
  }

  useEffect(() => {
    (async () => {
      const auth = await login("ops-admin");
      const t = auth.ok ? auth.data.access_token : null;
      setToken(t);
      await refresh(t);
    })();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  async function act(label, fn) {
    setMessage(`${label}...`);
    const res = await fn();
    setResult({ label, ok: res.ok, status: res.status, body: res.data });
    setMessage(res.ok ? `${label} done` : `${label} failed (${res.status})`);
    await refresh();
  }

  if (!token) return <section className="page"><div className="banner warn">Operator sign-in failed. Check the control service.</div></section>;

  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Replay and reconcile</h1>
        <p>Move a consumer back to an offset, then fold the stored events and compare with the live projection. Replays are idempotent: already-stored events change nothing.</p>
      </header>
      {message && <div className="banner fade-in">{message}</div>}

      <div className="grid-2">
        <div className="card fade-in">
          <h3>Consumers</h3>
          <table className="table compact">
            <thead><tr><th>Consumer</th><th>Checkpoint</th><th>Behind by</th></tr></thead>
            <tbody>
              {consumers && Object.values(consumers.consumers).map((c) => (
                <tr key={c.consumer}>
                  <td>{c.consumer}</td>
                  <td>{c.last_offset}</td>
                  <td>{c.consumer === "projector" ? consumers.projector_backlog_entries : consumers.indexer_pending_events} entries</td>
                </tr>
              ))}
            </tbody>
          </table>
          <div className="health"><span className={`dot ${consumers?.processor_healthy ? "ok" : "bad"}`} /> log head {consumers?.log_head ?? "-"}</div>

          <div className="row">
            <label>Consumer
              <select value={consumer} onChange={(e) => setConsumer(e.target.value)}>
                <option value="projector">projector</option>
                <option value="indexer">indexer</option>
              </select>
            </label>
            <label>Offset
              <input type="number" min="0" value={offset} onChange={(e) => setOffset(Number(e.target.value))} />
            </label>
            <button className="primary" onClick={() => act("Replay", () => control.replay(token, consumer, offset))}>Replay from offset</button>
          </div>
          <div className="row">
            <button onClick={() => act("Reconcile", () => control.reconcile(token))}>Reconcile projection</button>
            <button onClick={() => act("Rebuild projection", () => control.rebuild(token))}>Rebuild from history</button>
          </div>
        </div>

        <div className="card fade-in">
          <h3>Stream policy</h3>
          <ConfigRow label="Index switch (indexer_enabled)" value={String(config.indexer_enabled)} kind="bool"
            onSave={(v) => act("Set indexer_enabled", () => control.setConfig(token, "indexer_enabled", v === "true"))} />
          <ConfigRow label="Allowed lateness, seconds" value={config.allowed_lateness_seconds} kind="int"
            onSave={(v) => act("Set allowed lateness", () => control.setConfig(token, "allowed_lateness_seconds", Number(v)))} />
          <ConfigRow label="Live freshness window, seconds" value={config.live_max_age_seconds} kind="int"
            onSave={(v) => act("Set live window", () => control.setConfig(token, "live_max_age_seconds", Number(v)))} />
          <ConfigRow label="Index lag threshold, events" value={config.index_max_lag_events} kind="int"
            onSave={(v) => act("Set index lag threshold", () => control.setConfig(token, "index_max_lag_events", Number(v)))} />
          <h3>Principals</h3>
          <table className="table compact">
            <thead><tr><th>Principal</th><th>Kind</th><th>Status</th><th /></tr></thead>
            <tbody>
              {principals.map((p) => (
                <tr key={p.principal_id}>
                  <td><code>{p.principal_id}</code></td>
                  <td>{p.kind}</td>
                  <td><span className={`badge ${p.status === "active" ? "current" : "stale"}`}>{p.status}</span></td>
                  <td>
                    {p.kind === "producer" && p.status === "active" && (
                      <button className="ghost" onClick={() => act(`Revoke ${p.principal_id}`, () => control.revoke(token, p.principal_id, "revoked from UI"))}>Revoke</button>
                    )}
                    {p.kind === "producer" && p.status !== "active" && (
                      <button className="ghost" onClick={() => act(`Reinstate ${p.principal_id}`, () => control.reinstate(token, p.principal_id))}>Reinstate</button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      {result && (
        <div className="card fade-in result">
          <h3>{result.label}: <span className={`badge ${result.ok ? "current" : "stale"}`}>{result.ok ? "ok" : result.status}</span></h3>
          {result.label === "Reconcile" && result.body && (
            <p><span className={`badge ${result.body.reconciled ? "current" : "stale"}`}>{result.body.reconciled ? "RECONCILED" : "DIFFERENCES"}</span>{" "}
              {result.body.replayed_entities} entities replayed from {result.body.events_replayed} applied events.</p>
          )}
          <pre className="json">{JSON.stringify(result.body, null, 2)}</pre>
        </div>
      )}
    </section>
  );
}

function ConfigRow({ label, value, kind, onSave }) {
  const [draft, setDraft] = useState(String(value ?? ""));
  useEffect(() => setDraft(String(value ?? "")), [value]);
  return (
    <div className="row config-row">
      <label>{label}
        {kind === "bool" ? (
          <select value={draft} onChange={(e) => setDraft(e.target.value)}>
            <option value="true">on</option>
            <option value="false">off</option>
          </select>
        ) : (
          <input type="number" value={draft} onChange={(e) => setDraft(e.target.value)} />
        )}
      </label>
      <button onClick={() => onSave(draft)}>Save</button>
    </div>
  );
}
