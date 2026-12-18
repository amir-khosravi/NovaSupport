"""
RAG Indexer — embeds policy chunks and upserts them into Qdrant.

Idempotent: re-running recreates the collection with fresh vectors.

Run: python -m novasupport.rag.indexer
  or: python scripts/index_policies.py
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

from qdrant_client import QdrantClient
from qdrant_client.http.models import (
    Distance,
    PointStruct,
    VectorParams,
)

from novasupport.config.settings import PROJECT_ROOT, settings
from novasupport.rag.chunker import load_all_chunks
from novasupport.rag.embedder import EMBEDDING_DIM, embed_texts

logger = logging.getLogger(__name__)

COLLECTION_NAME = "novasupport_policies"
KNOWLEDGE_DIR = PROJECT_ROOT / "data" / "knowledge"


def get_client() -> QdrantClient:
    return QdrantClient(url=settings.qdrant.url)


def _recreate_collection(client: QdrantClient) -> None:
    """Drop (if exists) and recreate the collection."""
    existing = {c.name for c in client.get_collections().collections}
    if COLLECTION_NAME in existing:
        client.delete_collection(COLLECTION_NAME)
        logger.info("Deleted existing collection: %s", COLLECTION_NAME)

    client.create_collection(
        collection_name=COLLECTION_NAME,
        vectors_config=VectorParams(
            size=EMBEDDING_DIM,
            distance=Distance.COSINE,
        ),
    )
    logger.info(
        "Created collection '%s'  dim=%d  distance=COSINE",
        COLLECTION_NAME,
        EMBEDDING_DIM,
    )


def _table_rows_as_lines(text: str) -> str:
    """
    Markdown tables as plain lines: "| Clothing | 30 days |" becomes "Clothing: 30 days".

    The separator rows ("|-----|-----|") and pipes are dozens of tokens that carry no
    meaning but count against the embedding model's 256-token window and blur the vector.
    """
    lines = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("|"):
            cells = [c.strip() for c in stripped.strip("|").split("|")]
            if all(re.fullmatch(r":?-{2,}:?", c) for c in cells if c):
                continue
            lines.append(": ".join(c for c in cells if c))
        else:
            lines.append(line)
    return "\n".join(lines)


def embedding_text(chunk: dict) -> str:
    """
    The text that is embedded for a chunk: the document title, then the section, with
    tables flattened to lines.

    A section alone can lack the words a customer uses: "Return Window" is a table of
    product types and days that never says "return policy". Prefixing the document
    title puts the topic into every chunk's vector. The stored passage stays unchanged.
    """
    return f"{chunk['title']}\n\n{_table_rows_as_lines(chunk['text'])}"


def index_policies(
    knowledge_dir: Path = KNOWLEDGE_DIR,
    batch_size: int = 32,
    recreate: bool = True,
) -> int:
    """
    Load all markdown files, embed them, and upsert to Qdrant.

    Returns the number of chunks indexed.
    """
    client = get_client()

    if recreate:
        _recreate_collection(client)

    chunks = load_all_chunks(knowledge_dir)
    logger.info(
        "Loaded %d chunks from %d files", len(chunks), len(list(knowledge_dir.glob("*.md")))
    )

    # Embed in batches
    texts = [embedding_text(c) for c in chunks]
    all_vectors: list[list[float]] = []

    for start in range(0, len(texts), batch_size):
        batch = texts[start : start + batch_size]
        vectors = embed_texts(batch)
        all_vectors.extend(vectors)
        logger.info("Embedded chunks %d–%d", start, start + len(batch) - 1)

    # Build Qdrant points
    points = [
        PointStruct(
            id=i,
            vector=vector,
            payload={
                "chunk_id": chunk["chunk_id"],
                "policy_id": chunk["policy_id"],
                "title": chunk["title"],
                "section": chunk["section"],
                "text": chunk["text"],
                "source_file": chunk["source_file"],
            },
        )
        for i, (chunk, vector) in enumerate(zip(chunks, all_vectors))
    ]

    # Upsert all at once (demo scale — ~50 chunks is tiny)
    client.upsert(collection_name=COLLECTION_NAME, points=points)
    logger.info("Upserted %d points into '%s'", len(points), COLLECTION_NAME)

    return len(points)


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    n = index_policies()
    print(f"\nIndexed {n} policy chunks into Qdrant collection '{COLLECTION_NAME}'")
    sys.exit(0)
