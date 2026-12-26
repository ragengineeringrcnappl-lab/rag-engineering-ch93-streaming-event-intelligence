import React from "react";

// Age of the newest evidence against the live window. Green inside the window, amber to 2x, red beyond.
export default function FreshnessBar({ ageMs, windowSeconds }) {
  const ageSec = Math.max(0, (ageMs ?? 0) / 1000);
  const pct = Math.min(100, (ageSec / windowSeconds) * 100);
  const tone = ageSec <= windowSeconds ? "ok" : ageSec <= windowSeconds * 2 ? "warn" : "bad";
  return (
    <div className="fresh" title={`${Math.round(ageSec)} s old, window ${windowSeconds} s`}>
      <div className={`fresh-fill ${tone}`} style={{ width: `${pct}%` }} />
    </div>
  );
}
