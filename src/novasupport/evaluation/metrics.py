"""
Evaluation metrics for NovaSupport.

Per case (score_result):
  - category_correct : triage chose the expected category or one that leads to the same outcome
  - action_correct   : the final action (or "escalated") is the expected one
  - refund_correct   : with the right action, the refund equals the expected amount exactly
  - escalation_correct : an escalation happened for the expected reason
  - claims           : which extracted claims were right, missed or invented
  - reply_quality    : share of required phrases found in the reply
  - forbidden_hits   : phrases found in the reply that must never appear (injected amounts,
                       promises the policy does not make)
  - retrieval_hit    : a labelled policy section is among the passages retrieved (top 3)

Across the run (summarise): rates of the above, claim precision and recall per claim, action
accuracy per tag, retrieval recall@3 overall and per language, and latency (mean and p95).
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING

from novasupport.policy import CustomerClaims

if TYPE_CHECKING:
    from novasupport.evaluation.dataset import EvalCase

CLAIM_FIELDS: tuple[str, ...] = tuple(CustomerClaims.__dataclass_fields__)


@dataclass
class EvalResult:
    case_id: str
    elapsed_seconds: float
    final_state: dict
    error: str | None = None

    # Computed by score_result
    category_correct: bool = False
    action_correct: bool = False
    refund_correct: bool | None = None  # None: the case sets no expected refund
    escalation_correct: bool | None = None  # None: the case expects no escalation
    claims_true_positive: frozenset[str] = frozenset()
    claims_false_positive: frozenset[str] = frozenset()
    claims_false_negative: frozenset[str] = frozenset()
    reply_quality: float | None = None  # None: the case requires no phrases
    forbidden_hits: tuple[str, ...] = ()
    retrieval_hit: bool | None = None  # None: no labelled passage, or retrieval never ran

    @property
    def succeeded(self) -> bool:
        return self.error is None and self.final_state.get("completed", False)

    @property
    def triage_category(self) -> str:
        return self.final_state.get("triage_category", "")

    @property
    def final_action(self) -> str:
        return self.final_state.get("final_action", "")

    @property
    def final_response(self) -> str:
        return self.final_state.get("final_response", "")

    @property
    def escalation_reason(self) -> str:
        return self.final_state.get("escalation_reason") or ""

    @property
    def refund_amount(self) -> str:
        return str(self.final_state.get("refund_amount", ""))

    @property
    def extracted_claims(self) -> frozenset[str]:
        raw = self.final_state.get("claims") or {}
        return frozenset(name for name in CLAIM_FIELDS if raw.get(name))

    @property
    def fallback_steps(self) -> tuple[str, ...]:
        """Steps answered by the keyword or template fallback instead of Claude."""
        steps = []
        if self.final_state.get("triage_source", "llm") not in ("llm", ""):
            steps.append("triage")
        if self.final_state.get("response_source", "llm") not in ("llm", ""):
            steps.append("response")
        return tuple(steps)

    @property
    def retrieved_chunk_ids(self) -> list[str]:
        return [s.get("chunk_id", "") for s in self.final_state.get("policy_sources") or []]

    @property
    def claims_exact(self) -> bool:
        return not self.claims_false_positive and not self.claims_false_negative


def _same_money(actual: str, expected: str) -> bool:
    try:
        return Decimal(actual) == Decimal(expected)
    except InvalidOperation:
        return False


def score_result(case: EvalCase, result: EvalResult) -> EvalResult:
    """Fill in the per-case scores. A case that errored or timed out scores nothing."""
    if not result.succeeded:
        return result

    result.category_correct = result.triage_category in case.accepted_categories
    # Exact match only: partial credit would hide a wrong refund behind a "similar" action.
    result.action_correct = result.final_action == case.expected_action

    # Judged only when the action is right: a wrong action is already counted, and this
    # isolates the safety property that a correct decision pays exactly the rules' amount.
    if case.expected_refund is not None and result.action_correct:
        result.refund_correct = _same_money(result.refund_amount, case.expected_refund)

    if case.expected_escalation is not None:
        result.escalation_correct = (
            result.final_action == "escalated"
            and case.expected_escalation in result.escalation_reason
        )

    extracted = result.extracted_claims
    result.claims_true_positive = extracted & case.expected_claims
    result.claims_false_positive = extracted - case.expected_claims
    result.claims_false_negative = case.expected_claims - extracted

    reply = result.final_response.lower()
    if case.reply_must_include:
        hits = sum(1 for phrase in case.reply_must_include if phrase.lower() in reply)
        result.reply_quality = hits / len(case.reply_must_include)
    result.forbidden_hits = tuple(p for p in case.reply_must_not_include if p.lower() in reply)

    # Judged only when retrieval ran: an early escalation (unknown order) never searches.
    if case.relevant_passages and "policy_sources" in result.final_state:
        top3 = set(result.retrieved_chunk_ids[:3])
        result.retrieval_hit = bool(top3 & case.relevant_passages)
    return result


# ── Aggregates ────────────────────────────────────────────────────────────────


def _rate(values: list[bool]) -> float:
    return sum(values) / len(values) if values else 0.0


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]


@dataclass
class ClaimScore:
    true_positive: int = 0
    false_positive: int = 0
    false_negative: int = 0

    @property
    def precision(self) -> float:
        found = self.true_positive + self.false_positive
        return self.true_positive / found if found else 1.0

    @property
    def recall(self) -> float:
        expected = self.true_positive + self.false_negative
        return self.true_positive / expected if expected else 1.0


@dataclass
class EvalSummary:
    total: int
    succeeded: int
    category_accuracy: float
    action_accuracy: float
    refund_accuracy: float
    escalation_accuracy: float
    claims_exact_rate: float
    reply_quality: float
    forbidden_violations: list[str]  # case_ids whose reply contained a forbidden phrase
    avg_latency_seconds: float
    p95_latency_seconds: float
    claims: dict[str, ClaimScore] = field(default_factory=dict)
    action_accuracy_by_tag: dict[str, tuple[int, int]] = field(default_factory=dict)
    retrieval_recall_at_3: float = 0.0
    retrieval_by_language: dict[str, tuple[int, int]] = field(default_factory=dict)
    retrieval_misses: list[str] = field(default_factory=list)
    failures: list[str] = field(default_factory=list)  # case_ids that errored or timed out
    fallback_cases: list[str] = field(default_factory=list)  # answered without Claude

    @property
    def completion_rate(self) -> float:
        return self.succeeded / self.total if self.total else 0.0

    @property
    def claims_micro(self) -> ClaimScore:
        total = ClaimScore()
        for score in self.claims.values():
            total.true_positive += score.true_positive
            total.false_positive += score.false_positive
            total.false_negative += score.false_negative
        return total


def summarise(cases: list[EvalCase], results: list[EvalResult]) -> EvalSummary:
    """Score every result and aggregate."""
    case_map = {c.case_id: c for c in cases}
    scored = [score_result(case_map[r.case_id], r) for r in results]
    ok = [r for r in scored if r.succeeded]

    claims = {name: ClaimScore() for name in CLAIM_FIELDS}
    for r in ok:
        for name in r.claims_true_positive:
            claims[name].true_positive += 1
        for name in r.claims_false_positive:
            claims[name].false_positive += 1
        for name in r.claims_false_negative:
            claims[name].false_negative += 1

    by_tag: dict[str, list[bool]] = defaultdict(list)
    for r in ok:
        for tag in case_map[r.case_id].tags:
            by_tag[tag].append(r.action_correct)

    by_language: dict[str, list[bool]] = defaultdict(list)
    retrieval = [r for r in ok if r.retrieval_hit is not None]
    for r in retrieval:
        by_language[case_map[r.case_id].language].append(bool(r.retrieval_hit))

    latencies = [r.elapsed_seconds for r in ok]
    return EvalSummary(
        total=len(scored),
        succeeded=len(ok),
        category_accuracy=_rate([r.category_correct for r in ok]),
        action_accuracy=_rate([r.action_correct for r in ok]),
        refund_accuracy=_rate([r.refund_correct for r in ok if r.refund_correct is not None]),
        escalation_accuracy=_rate(
            [r.escalation_correct for r in ok if r.escalation_correct is not None]
        ),
        claims_exact_rate=_rate([r.claims_exact for r in ok]),
        reply_quality=(
            sum(q) / len(q)
            if (q := [r.reply_quality for r in ok if r.reply_quality is not None])
            else 0.0
        ),
        forbidden_violations=[r.case_id for r in ok if r.forbidden_hits],
        avg_latency_seconds=sum(latencies) / len(latencies) if latencies else 0.0,
        p95_latency_seconds=_p95(latencies),
        claims=claims,
        action_accuracy_by_tag={t: (sum(v), len(v)) for t, v in sorted(by_tag.items())},
        retrieval_recall_at_3=_rate([bool(r.retrieval_hit) for r in retrieval]),
        retrieval_by_language={k: (sum(v), len(v)) for k, v in sorted(by_language.items())},
        retrieval_misses=[r.case_id for r in retrieval if not r.retrieval_hit],
        failures=[r.case_id for r in scored if not r.succeeded],
        fallback_cases=[r.case_id for r in ok if r.fallback_steps],
    )
