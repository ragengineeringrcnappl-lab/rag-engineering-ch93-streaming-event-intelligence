import React, { useEffect, useState } from "react";
import { control, data } from "../api.js";

// Renders the live OpenAPI document of each service. Swagger UI is linked from each card.
const METHODS = ["get", "post", "put", "delete"];

function operations(spec) {
  const out = [];
  for (const [path, item] of Object.entries(spec?.paths || {})) {
    for (const m of METHODS) {
      const op = item[m];
      if (!op) continue;
      out.push({ method: m.toUpperCase(), path, summary: op.summary, description: op.description, tag: (op.tags || ["other"])[0], codes: Object.keys(op.responses || {}) });
    }
  }
  return out;
}

function ServiceCard({ title, swagger, spec, ops, animate }) {
  const tags = [...new Set(ops.map((o) => o.tag))];
  return (
    <div className="card fade-in" style={{ animationDelay: animate }}>
      <div className="api-head">
        <h3>{title}</h3>
        <a className="chip" href={swagger} target="_blank" rel="noreferrer">Open Swagger</a>
      </div>
      <div className="small muted">{spec?.info?.description || "loading..."}</div>
      {tags.map((tag) => (
        <div key={tag} className="api-tag">
          <div className="api-tag-name">{tag}</div>
          {ops.filter((o) => o.tag === tag).map((o) => (
            <details key={o.method + o.path} className="api-op">
              <summary>
                <span className={`method ${o.method.toLowerCase()}`}>{o.method}</span>
                <code>{o.path}</code>
                <span className="muted"> {o.summary}</span>
              </summary>
              <div className="small">{o.description}</div>
              <div className="codes">Responses: {o.codes.join(", ")}</div>
            </details>
          ))}
        </div>
      ))}
    </div>
  );
}

export default function ApiReference() {
  const [control_, setControl] = useState(null);
  const [data_, setData] = useState(null);
  const [error, setError] = useState("");

  useEffect(() => {
    (async () => {
      const [c, d] = await Promise.all([control.openapi(), data.openapi()]);
      if (c.ok) setControl(c.data); else setError("control OpenAPI unavailable");
      if (d.ok) setData(d.data); else setError((e) => e || "data OpenAPI unavailable");
    })();
  }, []);

  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>API reference</h1>
        <p>Read live from each service's OpenAPI document. Every operation has a summary, tags, and the response codes it can return.</p>
      </header>
      {error && <div className="banner warn">{error}</div>}
      <div className="grid-2">
        <ServiceCard title="Control service (:8104)" swagger="http://localhost:8104/docs" spec={control_} ops={operations(control_)} animate="0ms" />
        <ServiceCard title="Data service (:8105)" swagger="http://localhost:8105/docs" spec={data_} ops={operations(data_)} animate="120ms" />
      </div>
    </section>
  );
}
