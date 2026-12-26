import React, { useState } from "react";
import { data } from "../api.js";

const SAMPLES = [
  "Which routes are affected by the Central station closure right now?",
  "What is the current status of route R12?",
  "What did the Central station status show at 08:00?",
  "What is the substitution plan for route R12?",
  "How should I read the STALE freshness label?",
];

const WARNING_TONE = (w) => (w.startsWith("STALE") || w.startsWith("CONFLICT") || w.startsWith("INDEX") || w.startsWith("INJECTION") ? "warn" : "subtle");

// Ask the assistant. Shows the answer, its freshness metadata, every warning, and each citation's labels.
export default function Ask() {
  const [question, setQuestion] = useState(SAMPLES[0]);
  const [mode, setMode] = useState("auto");
  const [asOf, setAsOf] = useState("");
  const [routeId, setRouteId] = useState("");
  const [result, setResult] = useState(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function submit(e) {
    e?.preventDefault();
    setBusy(true);
    setError("");
    const body = { question, mode, top_k: 6 };
    if (asOf) body.as_of = new Date(asOf).toISOString();
    if (routeId) body.route_id = routeId.toUpperCase();
    const res = await data.ask(body);
    setBusy(false);
    if (res.ok) setResult(res.data);
    else { setResult(null); setError(res.data?.detail || `request failed (${res.status})`); }
  }

  const f = result?.freshness;
  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Ask the assistant</h1>
        <p>Ask about now or about a moment in time. The answer shows how old its evidence is, whether the index is behind, and whether sources conflict.</p>
      </header>

      <form className="card form fade-in" onSubmit={submit}>
        <label>Question
          <textarea aria-label="question" rows={2} value={question} onChange={(e) => setQuestion(e.target.value)} />
        </label>
        <div className="samples">
          {SAMPLES.map((s) => <button type="button" key={s} className="chip subtle" onClick={() => setQuestion(s)}>{s}</button>)}
        </div>
        <div className="row">
          <label>Mode
            <select aria-label="mode" value={mode} onChange={(e) => setMode(e.target.value)}>
              <option value="auto">Auto (from the wording)</option>
              <option value="now">Now (live state)</option>
              <option value="as_of">As of a time</option>
            </select>
          </label>
          <label>As of
            <input aria-label="as of" type="datetime-local" value={asOf} onChange={(e) => setAsOf(e.target.value)} />
          </label>
          <label>Route
            <input aria-label="route" placeholder="e.g. R12" value={routeId} onChange={(e) => setRouteId(e.target.value)} />
          </label>
          <button className="primary" disabled={busy}>{busy ? "Asking..." : "Ask"}</button>
        </div>
      </form>

      {error && <div className="banner warn fade-in">{error}</div>}

      {result && (
        <div className="grid-2 answer-grid">
          <div className="card fade-in">
            <div className="answer-head">
              <span className={`badge ${f.mode_used === "now" ? "current" : "historical"}`}>{f.mode_used === "now" ? "LIVE STATE" : `AS OF ${new Date(f.as_of).toLocaleString()}`}</span>
              <span className="muted small">{result.latency_ms} ms · {result.answer_source}</span>
            </div>
            <div className="answer">{result.answer || <span className="muted">No answer: {result.answer_source === "none" ? "no evidence in scope" : result.answer_source}.</span>}</div>
            {result.affected_routes.length > 0 && (
              <div className="routes">Affected routes: {result.affected_routes.map((r) => <span key={r} className="chip">{r}</span>)}</div>
            )}
            <div className="warnings">
              {f.warnings.length === 0 && <span className="chip subtle">no warnings</span>}
              {f.warnings.map((w) => <span key={w} className={`chip ${WARNING_TONE(w)}`}>{w.split(":")[0]}</span>)}
            </div>
            <table className="table compact">
              <tbody>
                <tr><td>Index status</td><td><span className={`badge ${f.index_status === "ok" ? "current" : "stale"}`}>{f.index_status}</span></td></tr>
                <tr><td>Partial result</td><td>{f.partial_result ? "yes" : "no"}</td></tr>
                <tr><td>Events not yet searchable</td><td>{f.index_pending_events}</td></tr>
                <tr><td>Newest projection age</td><td>{f.newest_projection_age_ms == null ? "n/a" : `${Math.round(f.newest_projection_age_ms / 1000)} s`}</td></tr>
              </tbody>
            </table>
            {result.freshness.warnings.map((w) => <div key={w} className="small muted">{w}</div>)}
          </div>

          <div className="card fade-in">
            <h3>Citations</h3>
            {result.citations.length === 0 && <div className="muted">Nothing cited. An answer without a verifiable citation is withheld.</div>}
            <ol className="citations">
              {result.citations.map((c, i) => (
                <li key={c.source_id + i} className="citation" style={{ animationDelay: `${i * 80}ms` }}>
                  <div className="cit-head">
                    <span className="qnum">[{c.n}]</span>
                    <strong>{c.title}</strong>
                    <span className={`badge ${c.freshness}`}>{c.freshness.toUpperCase()}</span>
                    {c.superseded && <span className="badge stale">SUPERSEDED</span>}
                    {c.injection_flags.length > 0 && <span className="badge stale">QUARANTINED</span>}
                  </div>
                  <div className="cit-meta muted small">
                    {c.event_time && <>event {new Date(c.event_time).toLocaleString()} · </>}
                    {c.ingest_time && <>ingested {new Date(c.ingest_time).toLocaleTimeString()} · </>}
                    source {c.source_version}{c.age_ms != null && <> · age {Math.round(c.age_ms / 1000)} s</>}
                  </div>
                  <div className="excerpt">{c.excerpt}</div>
                </li>
              ))}
            </ol>
            <details>
              <summary>Passages offered to the generator ({result.considered.length})</summary>
              <ul className="small">{result.considered.map((t, i) => <li key={i}>{t}</li>)}</ul>
            </details>
          </div>
        </div>
      )}
    </section>
  );
}
