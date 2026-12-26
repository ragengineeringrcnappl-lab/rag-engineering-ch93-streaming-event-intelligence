import React from "react";
import { ABOUT, CODE_STEPS, GLOSSARY, TOOLS } from "../content/kb.js";

export default function KnowledgeBase({ section }) {
  if (section === "kb-about") return <About />;
  if (section === "kb-glossary") return <Glossary />;
  if (section === "kb-tools") return <Tools />;
  return <Code />;
}

function About() {
  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>{ABOUT.title}</h1>
        <p>{ABOUT.summary}</p>
      </header>
      <div className="grid-2">
        <div className="card fade-in">
          <h3>Goals</h3>
          <ul>{ABOUT.goals.map((g) => <li key={g}>{g}</li>)}</ul>
          <h3>Personas</h3>
          <ul>{ABOUT.personas.map(([p, d]) => <li key={p}><strong>{p}.</strong> {d}</li>)}</ul>
        </div>
        <div className="card fade-in">
          <h3>Architecture</h3>
          <ul>{ABOUT.architecture.map((a) => <li key={a}>{a}</li>)}</ul>
          <h3>Scope</h3>
          <ul className="small">{ABOUT.scope.map((a) => <li key={a}>{a}</li>)}</ul>
        </div>
      </div>
      <div className="card fade-in">
        <h3>PRD acceptance tests and where they are proven</h3>
        <table className="table">
          <thead><tr><th>Area</th><th>Requirement</th><th>Evidence</th></tr></thead>
          <tbody>
            {ABOUT.acceptance.map(([a, r, e]) => <tr key={a}><td><strong>{a}</strong></td><td>{r}</td><td className="small">{e}</td></tr>)}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function Glossary() {
  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Term glossary</h1>
        <p>Terms used across the UI, the APIs and the code.</p>
      </header>
      <div className="card fade-in">
        <table className="table">
          <thead><tr><th>Term</th><th>Meaning</th></tr></thead>
          <tbody>{GLOSSARY.map(([t, d], i) => <tr key={t} className="fade-in" style={{ animationDelay: `${i * 15}ms` }}><td><strong>{t}</strong></td><td>{d}</td></tr>)}</tbody>
        </table>
      </div>
    </section>
  );
}

function Tools() {
  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Tools and frameworks</h1>
        <p>Every technology the project uses, and where it lives in the code.</p>
      </header>
      <div className="tool-grid">
        {TOOLS.map(([name, role, where], i) => (
          <div key={name} className="card tool fade-in" style={{ animationDelay: `${i * 40}ms` }}>
            <div className="tool-name">{name}</div>
            <div className="small">{role}</div>
            <div className="small muted"><code>{where}</code></div>
          </div>
        ))}
      </div>
    </section>
  );
}

function Code() {
  return (
    <section className="page">
      <header className="page-head fade-in">
        <h1>Explain the code</h1>
        <p>One event, from the producer to the answer, in the order the code runs it. Open the file named on each step.</p>
      </header>
      <ol className="walk">
        {CODE_STEPS.map((s, i) => (
          <li key={s.title} className="walk-step fade-in" style={{ animationDelay: `${i * 70}ms` }}>
            <div className="walk-title">{s.title}</div>
            <div className="walk-where"><code>{s.file}</code> · <code>{s.fn}</code></div>
            <div className="small">{s.body}</div>
          </li>
        ))}
      </ol>
    </section>
  );
}
