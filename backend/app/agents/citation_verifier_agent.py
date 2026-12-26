"""Citation verifier agent. Every [n] in the answer must name a passage that was actually given to the
generator. Invalid markers are removed. An answer with no verifiable citation is withheld."""

from __future__ import annotations

import re
from typing import Any

_MARK = re.compile(r"\[(\d+)\]")


def verify(answer: str, passages: list[dict[str, Any]]) -> tuple[str, list[dict[str, Any]], int]:
    """Return (verified_answer, cited_passages_in_order, removed_markers)."""
    if not answer or not passages:
        return "", [], 0
    removed = 0
    cited: list[int] = []

    def keep(match: re.Match) -> str:
        nonlocal removed
        n = int(match.group(1))
        if 1 <= n <= len(passages):
            if n not in cited:
                cited.append(n)
            return match.group(0)
        removed += 1
        return ""

    text = _MARK.sub(keep, answer).strip()
    if not cited:
        return "", [], removed
    return text, [dict(passages[n - 1], n=n) for n in cited], removed
