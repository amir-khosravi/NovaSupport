"""How PolicyRetriever builds and merges its searches (Qdrant itself is in tests/integration)."""

from __future__ import annotations

import logging
from unittest.mock import patch

from novasupport.rag.retriever import CATEGORY_QUERIES, EXPRESS_DELAY_QUERY, PolicyRetriever


def _hit(chunk_id: str, score: float, policy_id: str = "p") -> dict:
    return {
        "chunk_id": chunk_id,
        "policy_id": policy_id,
        "passage": chunk_id,
        "relevance_score": score,
    }


def _fake_search(results_by_query: dict[str, list[dict]]):
    def fake(query: str, top_k: int = 3, **_kwargs) -> list[dict]:
        return results_by_query.get(query, [])[:top_k]

    return fake


def test_without_a_message_only_the_category_query_runs() -> None:
    with patch("novasupport.rag.retriever.search", side_effect=_fake_search({})) as search:
        PolicyRetriever().retrieve("refund_request")
    assert [c.args[0] for c in search.call_args_list] == [CATEGORY_QUERIES["refund_request"]]


def test_the_question_and_the_category_are_both_searched_and_merged_by_score() -> None:
    question = "Do you offer a warranty on electronics?"
    results = {
        question: [_hit("warranty-1", 0.71, "warranty_policy"), _hit("faq-3", 0.40)],
        CATEGORY_QUERIES["general_inquiry"]: [_hit("faq-3", 0.45), _hit("support-1", 0.35)],
    }
    with patch("novasupport.rag.retriever.search", side_effect=_fake_search(results)):
        merged = PolicyRetriever().retrieve("general_inquiry", message=question, top_k=3)

    assert [h["chunk_id"] for h in merged] == ["warranty-1", "faq-3", "support-1"]
    # A chunk both searches found appears once, with its better score.
    assert merged[1]["relevance_score"] == 0.45


def test_express_delay_keeps_the_compensation_query() -> None:
    with patch("novasupport.rag.retriever.search", side_effect=_fake_search({})) as search:
        PolicyRetriever().retrieve("delivery_delay", shipping_method="express", message="late!")
    assert EXPRESS_DELAY_QUERY in [c.args[0] for c in search.call_args_list]


def test_the_customer_message_is_never_logged(caplog) -> None:
    secret = "my card 4111 and my address 12 Elm Street"
    with caplog.at_level(logging.DEBUG, logger="novasupport.rag.retriever"):
        with patch("novasupport.rag.retriever.search", side_effect=_fake_search({})):
            PolicyRetriever().retrieve("general_inquiry", message=secret)
    assert "Elm Street" not in caplog.text


def test_each_chunk_is_embedded_with_its_document_title() -> None:
    from novasupport.config.settings import PROJECT_ROOT
    from novasupport.rag.chunker import load_all_chunks
    from novasupport.rag.indexer import embedding_text

    chunks = load_all_chunks(PROJECT_ROOT / "data" / "knowledge")
    window = next(c for c in chunks if c["chunk_id"] == "return_policy__return_window")
    text = embedding_text(window)
    assert text.startswith("Return Policy\n\n")
    assert "Clothing and Footwear: 30 days from delivery" in text
    assert "|" not in text


def test_chunk_ids_are_unique() -> None:
    """The retriever merges hits by chunk_id, so two chunks must never share one."""
    from novasupport.config.settings import PROJECT_ROOT
    from novasupport.rag.chunker import load_all_chunks

    ids = [c["chunk_id"] for c in load_all_chunks(PROJECT_ROOT / "data" / "knowledge")]
    assert len(ids) == len(set(ids)), sorted({i for i in ids if ids.count(i) > 1})
