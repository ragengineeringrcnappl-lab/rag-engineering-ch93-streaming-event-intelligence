"""Reference ingestion agent. Indexes curated route playbooks and manuals separately from live events.
Documents are chunked with LangChain's splitter, embedded, and upserted. Unchanged documents are skipped."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from app.ingestion.chunking import chunk_text


def ingest_references(pool, embedder, path: str, embedding_model_id: str) -> dict:
    docs = json.loads(Path(path).read_text(encoding="utf-8"))["documents"]
    ingested = skipped = chunks_written = 0
    for doc in docs:
        content_hash = hashlib.sha256(doc["text"].encode("utf-8")).hexdigest()
        with pool.connection() as conn:
            existing = conn.execute(
                "SELECT content_sha256, embedding_model FROM retrieval.reference_chunks WHERE doc_id = %s AND chunk_index = 0",
                (doc["doc_id"],),
            ).fetchone()
            if existing and existing["content_sha256"] == content_hash and existing["embedding_model"] == embedding_model_id:
                skipped += 1
                continue
            chunks = chunk_text(doc["text"])
            vectors = embedder.embed_documents(chunks)
            with conn.transaction():
                conn.execute("DELETE FROM retrieval.reference_chunks WHERE doc_id = %s", (doc["doc_id"],))
                for i, (text, vec) in enumerate(zip(chunks, vectors)):
                    literal = "[" + ",".join(f"{v:.8f}" for v in vec) + "]"
                    conn.execute(
                        """INSERT INTO retrieval.reference_chunks
                           (doc_id, chunk_index, title, doc_kind, content, content_sha256, embedding, embedding_model, doc_version)
                           VALUES (%s, %s, %s, %s, %s, %s, %s::vector, %s, %s)""",
                        (doc["doc_id"], i, doc["title"], doc["kind"], text, content_hash, literal,
                         embedding_model_id, doc.get("version", "1")),
                    )
                    chunks_written += 1
            ingested += 1
    return {"documents_seen": len(docs), "documents_ingested": ingested, "documents_skipped": skipped,
            "chunks_written": chunks_written, "embedding_model": embedding_model_id}
