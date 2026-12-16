"""
RAG Retriever — semantic search over the Qdrant policy collection.

Uses direct HTTP calls to /points/search to avoid qdrant-client v1.18
redirecting search() to the newer /points/query endpoint (unsupported
on Qdrant server v1.9.4).

Usage:
    from novasupport.rag.retriever import PolicyRetriever

    retriever = PolicyRetriever()
    results = retriever.search("express delivery delayed refund", top_k=3)
    # [{"policy_id": "express_delivery_policy", "title": "...", "passage": "...", "relevance_score": 0.94}]
"""

from __future__ import annotations

import logging
from functools import lru_cache

import httpx

from novasupport.config.settings import settings
from novasupport.rag.embedder import embed_query
from novasupport.rag.indexer import COLLECTION_NAME
from novasupport.streaming.schemas import TicketCategory

logger = logging.getLogger(__name__)

MAX_PASSAGE_CHARS = 600

# One retrieval query per ticket category (see novasupport.streaming.schemas.TicketCategory).
CATEGORY_QUERIES: dict[str, str] = {
    TicketCategory.DELIVERY_DELAY: "delivery delayed late shipment customer rights",
    TicketCategory.REFUND_REQUEST: "refund policy eligibility how to request money back",
    TicketCategory.WRONG_ITEM: "wrong or damaged item received return exchange replacement",
    TicketCategory.BILLING_ISSUE: "payment problem billing duplicate charge investigation",
    TicketCategory.GENERAL_INQUIRY: "customer support policy help contact",
}
EXPRESS_DELAY_QUERY = "delivery delayed shipping fee refund compensation express"


@lru_cache(maxsize=1)
def _qdrant_url() -> str:
    return settings.qdrant.url.rstrip("/")


def _extract_passage(text: str, max_chars: int = MAX_PASSAGE_CHARS) -> str:
    import re

    text = re.sub(r"\|[-:]+\|[-:\s|]+", "", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    lines = text.strip().splitlines()
    if lines and lines[0].startswith("#"):
        lines = lines[1:]
    text = "\n".join(lines).strip()

    if len(text) <= max_chars:
        return text
    truncated = text[:max_chars]
    last_period = truncated.rfind(". ")
    if last_period > max_chars // 2:
        return truncated[: last_period + 1]
    return truncated + "..."


def search(
    query: str,
    top_k: int = 3,
    score_threshold: float = 0.30,
    filter_policy_ids: list[str] | None = None,
) -> list[dict]:
    """
    Semantic search over policy chunks via direct HTTP to /points/search.

    Returns:
        List of dicts: [{policy_id, title, section, passage, relevance_score, chunk_id}]
    """
    query_vector = embed_query(query)

    payload: dict = {
        "vector": query_vector,
        "limit": top_k,
        "score_threshold": score_threshold,
        "with_payload": True,
    }
    if filter_policy_ids:
        payload["filter"] = {"must": [{"key": "policy_id", "match": {"any": filter_policy_ids}}]}

    url = f"{_qdrant_url()}/collections/{COLLECTION_NAME}/points/search"
    response = httpx.post(url, json=payload, timeout=10.0)
    response.raise_for_status()

    hits = response.json().get("result", [])

    results = []
    for hit in hits:
        p = hit.get("payload") or {}
        results.append(
            {
                "policy_id": p.get("policy_id", "unknown"),
                "title": p.get("title", ""),
                "section": p.get("section", ""),
                "passage": _extract_passage(p.get("text", "")),
                "relevance_score": round(float(hit.get("score", 0.0)), 4),
                "chunk_id": p.get("chunk_id", ""),
            }
        )

    logger.debug(
        "RAG search query=%r  hits=%d  top_score=%.3f",
        query[:60],
        len(results),
        results[0]["relevance_score"] if results else 0.0,
    )
    return results


class PolicyRetriever:
    """Wrapper around search() that builds a query from structured ticket inputs."""

    def retrieve(
        self,
        category: str,
        shipping_method: str = "standard",
        top_k: int = 3,
    ) -> list[dict]:
        query = CATEGORY_QUERIES.get(category, CATEGORY_QUERIES[TicketCategory.GENERAL_INQUIRY])
        if category == TicketCategory.DELIVERY_DELAY and shipping_method == "express":
            query = EXPRESS_DELAY_QUERY

        logger.info(
            "RAG retrieve  category=%s  shipping=%s  query=%r",
            category,
            shipping_method,
            query,
        )
        return search(query, top_k=top_k)
