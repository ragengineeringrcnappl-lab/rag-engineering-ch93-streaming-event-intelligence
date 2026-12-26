"""Feature flags. Each flag can be overridden with an FF_<NAME> environment variable.

Azure flags switch Azure OpenAI resources on or off without a code change. In Azure Container
Apps they are plain environment variables (FF_AZURE_EMBEDDINGS_ENABLED, FF_AZURE_CHAT_ENABLED).
"""

from __future__ import annotations

import os
from collections.abc import Mapping

DEFAULT_FLAGS: dict[str, bool] = {
    # Use Azure OpenAI text-embedding-3-large instead of the offline hashing embedder.
    "azure_embeddings_enabled": False,
    # Use an Azure OpenAI chat deployment for answer generation instead of the extractive answerer.
    "azure_chat_enabled": False,
    # Exclude vector evidence from "now" answers when the indexer is past the lag threshold.
    "index_lag_guard_enabled": True,
    # Reject producer publishes with HTTP 429 when the unprocessed backlog exceeds the limit.
    "backpressure_enabled": True,
}

_TRUTHY = {"1", "true", "yes", "on"}


def load_flags(environ: Mapping[str, str] | None = None) -> dict[str, bool]:
    env = os.environ if environ is None else environ
    flags = dict(DEFAULT_FLAGS)
    for name in DEFAULT_FLAGS:
        key = f"FF_{name.upper()}"
        if key in env:
            flags[name] = env[key].strip().lower() in _TRUTHY
    return flags
