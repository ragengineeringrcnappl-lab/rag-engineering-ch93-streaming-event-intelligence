"""Dependency container built once per process and passed to agents and workflows."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class Deps:
    settings: Any
    flags: dict[str, bool]
    pool: Any
    embedder: Any
    answerer: Any
    embedding_model_id: str
