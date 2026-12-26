import React from "react";
import Counter from "./Counter.jsx";

export default function Stat({ label, value, hint, tone = "" }) {
  return (
    <div className={`stat ${tone}`}>
      <div className="stat-value"><Counter value={value} /></div>
      <div className="stat-label">{label}</div>
      {hint && <div className="stat-hint">{hint}</div>}
    </div>
  );
}
