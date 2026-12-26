"""Question router agent. Decides whether a question asks for the live state ("what is happening now?")
or the state at a moment ("what happened at 08:00?"). The caller can force the mode with `mode`."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

_NOW = re.compile(r"\b(now|currently|current|right now|at the moment|live|today so far)\b", re.IGNORECASE)
_CLOCK = re.compile(r"\b(?:at\s+)?([01]?\d|2[0-3]):([0-5]\d)\b")
_ROUTE = re.compile(r"\b(R\d{1,3})\b", re.IGNORECASE)


@dataclass(frozen=True)
class Route:
    mode: str  # "now" or "as_of"
    as_of: datetime | None
    route_id: str | None
    reason: str


def parse_route(question: str) -> str | None:
    match = _ROUTE.search(question)
    return match.group(1).upper() if match else None


def route_question(question: str, mode: str, as_of: datetime | None, now: datetime, route_id: str | None) -> Route:
    route_id = route_id or parse_route(question)
    if mode == "now":
        return Route("now", None, route_id, "caller asked for live state")
    if mode == "as_of":
        if as_of is None:
            as_of = _clock_on_today(question, now)
        if as_of is None:
            raise ValueError("as_of mode needs an as_of timestamp or a clock time such as 08:00 in the question")
        return Route("as_of", as_of, route_id, "caller asked for a point in time")
    # auto
    if _NOW.search(question):
        return Route("now", None, route_id, "wording refers to the present")
    clock = _clock_on_today(question, now)
    if clock is not None:
        return Route("as_of", clock, route_id, "wording names a clock time")
    return Route("now", None, route_id, "no time reference, defaulting to live state")


def _clock_on_today(question: str, now: datetime) -> datetime | None:
    match = _CLOCK.search(question)
    if not match:
        return None
    today = now.astimezone(timezone.utc).date()
    return datetime(today.year, today.month, today.day, int(match.group(1)), int(match.group(2)), tzinfo=timezone.utc)
