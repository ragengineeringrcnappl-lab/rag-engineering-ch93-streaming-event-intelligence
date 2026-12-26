import React from "react";

// Animated architecture diagram. Dashes flow along each connector; the box glow follows the stage order.
const NODES = [
  { id: "p", x: 10, y: 60, w: 130, h: 56, title: "Producers", sub: "token + source + type" },
  { id: "g", x: 175, y: 60, w: 130, h: 56, title: "Producer gate", sub: "data :8105" },
  { id: "l", x: 340, y: 60, w: 130, h: 56, title: "Durable log", sub: "stream.event_log" },
  { id: "pr", x: 505, y: 20, w: 150, h: 56, title: "Projector", sub: "validate, dedup, project" },
  { id: "ix", x: 505, y: 105, w: 150, h: 56, title: "Indexer", sub: "embed, pgvector" },
  { id: "q", x: 700, y: 60, w: 150, h: 56, title: "Query workflow", sub: "LangGraph, freshness" },
  { id: "a", x: 700, y: 150, w: 150, h: 40, title: "Answer + citations", sub: "verified" },
];
const EDGES = [["p", "g"], ["g", "l"], ["l", "pr"], ["l", "ix"], ["pr", "q"], ["ix", "q"], ["q", "a"]];

function centre(n, side) {
  if (side === "right") return [n.x + n.w, n.y + n.h / 2];
  if (side === "left") return [n.x, n.y + n.h / 2];
  return [n.x + n.w / 2, n.y + n.h / 2];
}

export default function Architecture() {
  const byId = Object.fromEntries(NODES.map((n) => [n.id, n]));
  return (
    <svg className="arch" viewBox="0 0 870 200" role="img" aria-label="Architecture: producers, gate, durable log, projector and indexer, query workflow, answer">
      <defs>
        <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto">
          <path d="M 0 0 L 10 5 L 0 10 z" fill="#0f766e" />
        </marker>
      </defs>
      {EDGES.map(([from, to], i) => {
        const a = byId[from], b = byId[to];
        const [x1, y1] = centre(a, "right");
        const [x2, y2] = centre(b, "left");
        const mid = (x1 + x2) / 2;
        return (
          <path key={`${from}-${to}`} className="flow" style={{ animationDelay: `${i * 0.25}s` }}
            d={`M ${x1} ${y1} C ${mid} ${y1}, ${mid} ${y2}, ${x2} ${y2}`} markerEnd="url(#arrow)" />
        );
      })}
      {NODES.map((n, i) => (
        <g key={n.id} className="node" style={{ animationDelay: `${i * 0.12}s` }}>
          <rect x={n.x} y={n.y} width={n.w} height={n.h} rx="10" />
          <text x={n.x + n.w / 2} y={n.y + 23} textAnchor="middle" className="node-title">{n.title}</text>
          <text x={n.x + n.w / 2} y={n.y + 41} textAnchor="middle" className="node-sub">{n.sub}</text>
        </g>
      ))}
    </svg>
  );
}
