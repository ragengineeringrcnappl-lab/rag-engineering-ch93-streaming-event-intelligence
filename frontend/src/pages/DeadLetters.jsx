import React, { useEffect, useState } from "react";
import { control, login } from "../api.js";
import Stat from "../components/Gauge.jsx";

// Dead letters with reason codes, and the producer gate's decisions. Operator only.
export default function DeadLetters() {
  const [token, setToken] = useState(null);
  const [dead, setDead] = useState([]);
  const [gate, setGate] = useState([]);
  const [error, setError] = useState("");

  useEffect(() => {
    (async () => {
      const auth = await login("ops-admin");
      if (!auth.ok) { setError("operator sign-in failed"); return; }
      setToken(auth.data.access_token);
      const [d, g] = await Promise.all([control.deadLetters(auth.data.access_token), control.gateDecisions(auth.data.access_token)]);
      if (d.ok) setDead(d.data); else setError(d.data?.detail || "dead letters unavailable");
      if (g.ok) setGate(g.data);
    })();
  }, []);

  const byReason = dead.reduce((acc, row) => ({ ...acc, [row.reason_code]: (acc[row.reason_code] || 0) + 1 }), {});
  const denied = gate.filter((g) => g.decision === "deny").length;

  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Dead letters and gate decisions</h1>
        <p>Every rejected log entry keeps its raw body and a reason code. Every producer decision is recorded in an append-only table.</p>
      </header>
      {error && <div className="banner warn">{error}</div>}
      <div className="stats fade-in">
        <Stat label="Dead letters" value={dead.length} tone={dead.length ? "bad" : ""} />
        <Stat label="Distinct reason codes" value={Object.keys(byReason).length} />
        <Stat label="Gate decisions shown" value={gate.length} />
        <Stat label="Denied at the gate" value={denied} tone={denied ? "warn" : ""} />
      </div>
      <div className="card fade-in">
        <h3>Dead-lettered log entries</h3>
        {dead.length === 0 && <div className="muted">No dead letters.</div>}
        <table className="table">
          <thead><tr><th>Offset</th><th>Producer</th><th>Event id</th><th>Reason</th><th>Detail</th><th>When</th></tr></thead>
          <tbody>
            {dead.map((d) => (
              <tr key={d.id} className="fade-in">
                <td>{d.log_offset}</td><td><code>{d.producer_id}</code></td><td><code>{d.event_id || "-"}</code></td>
                <td><span className="badge stale">{d.reason_code}</span></td><td>{d.detail}</td>
                <td className="small">{new Date(d.created_at).toLocaleTimeString()}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="card fade-in">
        <h3>Producer gate decisions</h3>
        <table className="table compact">
          <thead><tr><th>When</th><th>Principal</th><th>Event type</th><th>Decision</th><th>Reason</th></tr></thead>
          <tbody>
            {gate.map((g) => (
              <tr key={g.id}>
                <td className="small">{new Date(g.decided_at).toLocaleTimeString()}</td>
                <td><code>{g.principal_id}</code></td><td>{g.event_type}</td>
                <td><span className={`badge ${g.decision === "allow" ? "current" : "stale"}`}>{g.decision}</span></td>
                <td>{g.reason_code}</td>
              </tr>
            ))}
          </tbody>
        </table>
        {!token && <div className="muted small">Sign-in needed to read these records.</div>}
      </div>
    </section>
  );
}
