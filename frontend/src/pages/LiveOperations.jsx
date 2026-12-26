import React, { useEffect, useState } from "react";
import { control, data } from "../api.js";
import Architecture from "../components/Architecture.jsx";
import FreshnessBar from "../components/FreshnessBar.jsx";
import Pipeline from "../components/Pipeline.jsx";
import Stat from "../components/Gauge.jsx";

const PATH = [
  { key: "gate", label: "Producer gate", sub: "token, source, event type" },
  { key: "log", label: "Durable log", sub: "append, 202 to the producer" },
  { key: "validate", label: "Validate", sub: "contract and reason codes" },
  { key: "dedup", label: "De-duplicate", sub: "event id and sequence" },
  { key: "project", label: "Project", sub: "last-writer-wins by event time" },
  { key: "index", label: "Index", sub: "embed into pgvector" },
  { key: "answer", label: "Answer", sub: "labelled, cited, verified" },
];

// Live operations: freshness, lag and outcomes, refreshed every three seconds.
export default function LiveOperations() {
  const [status, setStatus] = useState(null);
  const [consumers, setConsumers] = useState(null);
  const [projections, setProjections] = useState([]);
  const [error, setError] = useState("");

  useEffect(() => {
    let alive = true;
    async function refresh() {
      const [s, c, p] = await Promise.all([data.status(), control.consumers(), data.projections()]);
      if (!alive) return;
      if (s.ok) setStatus(s.data); else setError(s.data?.detail || "data service unavailable");
      if (c.ok) setConsumers(c.data);
      if (p.ok) setProjections(p.data);
    }
    refresh();
    const timer = setInterval(refresh, 3000);
    return () => { alive = false; clearInterval(timer); };
  }, []);

  const windowSeconds = status?.config?.live_max_age_seconds ?? 900;
  const outcomes = consumers?.outcomes || {};

  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Live operations</h1>
        <p>What the stream has done, how far behind the consumers are, and how fresh the current state is. Refreshes every three seconds.</p>
      </header>
      {error && <div className="banner warn">{error}</div>}

      <div className="stats fade-in">
        <Stat label="Stored events" value={outcomes.stored || 0} tone="ok" hint="applied or history-only" />
        <Stat label="Duplicates absorbed" value={outcomes.duplicate || 0} hint="no state change" />
        <Stat label="Dead-lettered" value={outcomes.dead_lettered || 0} tone={outcomes.dead_lettered ? "bad" : ""} hint="with reason codes" />
        <Stat label="Projector backlog" value={consumers?.projector_backlog_entries || 0} tone={consumers?.projector_backlog_entries ? "warn" : ""} hint="log entries not yet projected" />
        <Stat label="Index pending" value={status?.index_pending_events || 0} tone={status?.index_pending_events ? "warn" : ""} hint="events not yet searchable" />
        <Stat label="Projections" value={projections.length} hint="one per entity" />
      </div>

      <div className="grid-2">
        <div className="card fade-in">
          <h3>Event path</h3>
          <Pipeline steps={PATH} activeIndex={PATH.length} />
          <div className="health">
            <span className={`dot ${consumers?.processor_healthy ? "ok" : "bad"}`} />
            Processor {consumers?.processor_healthy ? "heartbeat healthy" : "not reporting"}
          </div>
          <table className="table compact">
            <thead><tr><th>Consumer</th><th>Checkpoint</th><th>Watermark (event time)</th></tr></thead>
            <tbody>
              {consumers && Object.values(consumers.consumers).map((c) => (
                <tr key={c.consumer}>
                  <td>{c.consumer}</td>
                  <td>{c.last_offset} / {consumers.log_head}</td>
                  <td>{c.max_event_time ? new Date(c.max_event_time).toLocaleTimeString() : "none yet"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="card fade-in">
          <h3>Architecture</h3>
          <Architecture />
        </div>
      </div>

      <div className="card fade-in">
        <h3>Current state by entity</h3>
        <p className="muted">Bar length is the age of the last event against the {windowSeconds} s live window. Green is CURRENT; amber and red are STALE.</p>
        <div className="proj-list">
          {projections.length === 0 && <div className="muted">No projections yet. Publish events in the Event simulator.</div>}
          {projections.map((p, i) => {
            const stale = (p.age_ms ?? 0) > windowSeconds * 1000;
            return (
              <div key={p.entity_id} className="proj-row" style={{ animationDelay: `${i * 60}ms` }}>
                <div className="proj-id">
                  <strong>{p.entity_id}</strong>
                  <span className="muted"> · v{p.projection_version} · routes {p.route_ids.join(", ") || "none"}</span>
                </div>
                <div className="proj-status">{p.state?.status || "unknown"}</div>
                <FreshnessBar ageMs={p.age_ms} windowSeconds={windowSeconds} />
                <span className={`badge ${stale ? "stale" : "current"}`}>{stale ? "STALE" : "CURRENT"}</span>
                <span className="muted small">last event {new Date(p.last_event_time).toLocaleTimeString()}</span>
              </div>
            );
          })}
        </div>
      </div>
    </section>
  );
}
