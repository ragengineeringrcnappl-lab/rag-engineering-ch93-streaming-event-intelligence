"""Runtime configuration from environment variables (12-factor style).

Every secret has a development default so `docker compose up` works out of the box.
`validate()` refuses those defaults when ENVIRONMENT=production.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

DEV_SECRET_MARKER = "change-me"


@dataclass(frozen=True)
class Settings:
    service_name: str
    environment: str
    database_url: str
    stream_signing_key: str
    token_ttl_seconds: int
    embedding_model_id: str
    embedding_dimensions: int
    principals_path: str
    reference_corpus_path: str
    max_event_bytes: int
    processor_poll_seconds: float
    processor_batch_size: int
    index_max_retries: int
    backlog_limit: int

    def validate(self) -> None:
        if self.environment == "production":
            if self.stream_signing_key == DEV_SECRET_MARKER or len(self.stream_signing_key) < 32:
                raise RuntimeError("STREAM_SIGNING_KEY must be a strong secret (32+ chars) in production")


def load_settings() -> Settings:
    settings = Settings(
        service_name=os.getenv("SERVICE_NAME", "data"),
        environment=os.getenv("ENVIRONMENT", "development"),
        database_url=os.getenv("DATABASE_URL", "postgresql://transit:transit@localhost:5432/transit_events"),
        stream_signing_key=os.getenv("STREAM_SIGNING_KEY", DEV_SECRET_MARKER),
        token_ttl_seconds=int(os.getenv("TOKEN_TTL_SECONDS", "900")),
        embedding_model_id=os.getenv("EMBEDDING_MODEL_ID", "local-hash-1536"),
        embedding_dimensions=int(os.getenv("EMBEDDING_DIMENSIONS", "1536")),
        principals_path=os.getenv("PRINCIPALS_PATH", "/app/data/fixtures/principals.json"),
        reference_corpus_path=os.getenv("REFERENCE_CORPUS_PATH", "/app/data/fixtures/transit_reference.json"),
        max_event_bytes=int(os.getenv("MAX_EVENT_BYTES", "65536")),
        processor_poll_seconds=float(os.getenv("PROCESSOR_POLL_SECONDS", "0.2")),
        processor_batch_size=int(os.getenv("PROCESSOR_BATCH_SIZE", "200")),
        index_max_retries=int(os.getenv("INDEX_MAX_RETRIES", "3")),
        backlog_limit=int(os.getenv("BACKLOG_LIMIT", "5000")),
    )
    settings.validate()
    return settings
