import React, { useState } from "react";
import Ask from "./pages/Ask.jsx";
import Simulator from "./pages/Simulator.jsx";
import Replay from "./pages/Replay.jsx";
import DeadLetters from "./pages/DeadLetters.jsx";
import ApiReference from "./pages/ApiReference.jsx";
import LiveOperations from "./pages/LiveOperations.jsx";
import KnowledgeBase from "./pages/KnowledgeBase.jsx";
import CheckUnderstanding from "./pages/CheckUnderstanding.jsx";

const MENU = [
  { key: "live", label: "Live operations", icon: "◉" },
  { key: "ask", label: "Ask the assistant", icon: "◎" },
  { key: "sim", label: "Event simulator", icon: "⇡" },
  { key: "ops", label: "Replay and reconcile", icon: "↺" },
  { key: "dlq", label: "Dead letters", icon: "⚠" },
  { key: "api", label: "API reference", icon: "</>" },
];

const KB_MENU = [
  { key: "kb-about", label: "About this Project", icon: "ⓘ" },
  { key: "kb-glossary", label: "Term Glossary", icon: "Aa" },
  { key: "kb-tools", label: "Tools & Frameworks", icon: "⚙" },
  { key: "kb-code", label: "Explain the Code", icon: "{ }" },
];

export default function App() {
  const [view, setView] = useState("live");
  const [menuOpen, setMenuOpen] = useState(true);

  function Item({ item }) {
    return (
      <button className={`nav-item ${view === item.key ? "active" : ""}`} onClick={() => setView(item.key)}>
        <span className="nav-icon">{item.icon}</span>
        <span>{item.label}</span>
      </button>
    );
  }

  return (
    <div className={`shell ${menuOpen ? "" : "collapsed"}`}>
      <aside className="sidebar">
        <div className="brand">
          <div className="logo">TEI</div>
          <div>
            <div className="brand-title">Transit Event Intelligence</div>
            <div className="brand-sub">Chapter 93 · Streaming RAG</div>
          </div>
        </div>
        <nav className="menu">
          <div className="menu-label">Workspace</div>
          {MENU.map((item) => <Item key={item.key} item={item} />)}
          <div className="menu-label">Knowledge Base</div>
          <div className={`kb-group ${KB_MENU.some((k) => k.key === view) ? "open" : ""}`}>
            {KB_MENU.map((item) => <Item key={item.key} item={item} />)}
          </div>
        </nav>
        <div className="menu-bottom">
          <button className={`nav-item ${view === "check" ? "active" : ""}`} onClick={() => setView("check")}>
            <span className="nav-icon">✓</span>
            <span>Check My Understanding</span>
          </button>
        </div>
      </aside>
      <div className="main">
        <header className="topbar">
          <button className="ghost" onClick={() => setMenuOpen(!menuOpen)} aria-label="toggle menu">☰</button>
          <div className="signin">
            <span className="chip subtle"><a href="http://localhost:8104/docs" target="_blank" rel="noreferrer">Control Swagger</a></span>
            <span className="chip subtle"><a href="http://localhost:8105/docs" target="_blank" rel="noreferrer">Data Swagger</a></span>
          </div>
        </header>
        <main className="content" key={view}>
          {view === "live" && <LiveOperations />}
          {view === "ask" && <Ask />}
          {view === "sim" && <Simulator />}
          {view === "ops" && <Replay />}
          {view === "dlq" && <DeadLetters />}
          {view === "api" && <ApiReference />}
          {view.startsWith("kb-") && <KnowledgeBase section={view} />}
          {view === "check" && <CheckUnderstanding />}
        </main>
      </div>
    </div>
  );
}
