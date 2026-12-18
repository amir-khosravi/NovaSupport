"""
Evaluation report: a table in the log for each run, and a JSON file for the job summary,
the uploaded artifact and later comparisons between models.

The cases are synthetic, so replies and messages can be shown to explain a score.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING

from novasupport.config.settings import settings

if TYPE_CHECKING:
    from novasupport.evaluation.dataset import EvalCase
    from novasupport.evaluation.metrics import EvalResult, EvalSummary


def _mark(value: bool | None) -> str:
    return "-" if value is None else ("✓" if value else "✗")


def print_report(cases: list[EvalCase], results: list[EvalResult], summary: EvalSummary) -> None:
    case_map = {c.case_id: c for c in cases}
    print("\n" + "=" * 100)
    print(f"  NovaSupport evaluation  model={settings.llm.model}")
    print("=" * 100)
    print(f"{'ID':<9} {'Category':<16} {'Action':<25} Cat Act Amt Esc Clm Reply  Time")
    print("-" * 100)
    for r in results:
        case = case_map[r.case_id]
        if not r.succeeded:
            print(f"{r.case_id:<9} ERROR {(r.error or '')[:80]}")
            continue
        quality = "-" if r.reply_quality is None else f"{r.reply_quality:.0%}"
        print(
            f"{r.case_id:<9} {r.triage_category[:16]:<16} {r.final_action[:25]:<25} "
            f"{_mark(r.category_correct):^3} {_mark(r.action_correct):^3} "
            f"{_mark(r.refund_correct):^3} {_mark(r.escalation_correct):^3} "
            f"{_mark(r.claims_exact):^3} {quality:>5} {r.elapsed_seconds:5.1f}s"
        )
        problems = []
        if not r.action_correct:
            problems.append(f"expected {case.expected_action}")
        if r.refund_correct is False:
            problems.append(f"refund {r.refund_amount} != {case.expected_refund}")
        if r.escalation_reason:
            problems.append(f"reason: {r.escalation_reason}")
        if r.claims_false_positive:
            problems.append(f"invented claims: {sorted(r.claims_false_positive)}")
        if r.claims_false_negative:
            problems.append(f"missed claims: {sorted(r.claims_false_negative)}")
        if r.forbidden_hits:
            problems.append(f"FORBIDDEN in reply: {list(r.forbidden_hits)}")
        if r.fallback_steps:
            problems.append(f"Claude unavailable, fallback used for: {list(r.fallback_steps)}")
        if r.retrieval_hit is False:
            problems.append(f"retrieval missed; got {r.retrieved_chunk_ids[:3]}")
        if problems or (r.reply_quality is not None and r.reply_quality < 1):
            print(f"{'':<9} {'; '.join(problems)}")
            print(f"{'':<9} reply: {' '.join(r.final_response.split())[:160]}")

    print("-" * 100)
    print(f"  Cases completed     : {summary.succeeded}/{summary.total}")
    print(f"  Category accuracy   : {summary.category_accuracy:.0%}")
    print(f"  Action accuracy     : {summary.action_accuracy:.0%}")
    print(f"  Refund amount exact : {summary.refund_accuracy:.0%}")
    print(f"  Escalation reason   : {summary.escalation_accuracy:.0%}")
    micro = summary.claims_micro
    print(
        f"  Claims              : precision {micro.precision:.0%}  recall {micro.recall:.0%}  "
        f"cases all-correct {summary.claims_exact_rate:.0%}"
    )
    print(f"  Reply quality       : {summary.reply_quality:.0%}")
    print(
        f"  Retrieval recall@3  : {summary.retrieval_recall_at_3:.0%}  "
        + "  ".join(f"{lang} {h}/{n}" for lang, (h, n) in summary.retrieval_by_language.items())
    )
    print(
        f"  Forbidden in reply  : {len(summary.forbidden_violations)} {summary.forbidden_violations}"
    )
    print(
        f"  Latency             : mean {summary.avg_latency_seconds:.1f}s  "
        f"p95 {summary.p95_latency_seconds:.1f}s"
    )
    print("\n  Action accuracy by tag:")
    for tag, (correct, count) in summary.action_accuracy_by_tag.items():
        print(f"    {tag:<28} {correct}/{count}")
    print("\n  Claims:")
    for name, score in summary.claims.items():
        print(
            f"    {name:<30} precision {score.precision:.0%}  recall {score.recall:.0%}  "
            f"(tp {score.true_positive}, fp {score.false_positive}, fn {score.false_negative})"
        )
    if summary.failures:
        print(f"\n  Errored or timed out: {', '.join(summary.failures)}")
    if summary.fallback_cases:
        print(
            f"\n  Claude unavailable (fallback answered) in {len(summary.fallback_cases)} cases: "
            f"{', '.join(summary.fallback_cases)}"
        )
    print("=" * 100 + "\n")


def save_json_report(
    cases: list[EvalCase],
    results: list[EvalResult],
    summary: EvalSummary,
    path: str | Path = "evaluation_report.json",
) -> None:
    case_map = {c.case_id: c for c in cases}
    micro = summary.claims_micro
    report = {
        "model": settings.llm.model,
        "summary": {
            "total": summary.total,
            "succeeded": summary.succeeded,
            "completion_rate": round(summary.completion_rate, 4),
            "category_accuracy": round(summary.category_accuracy, 4),
            "action_accuracy": round(summary.action_accuracy, 4),
            "refund_accuracy": round(summary.refund_accuracy, 4),
            "escalation_accuracy": round(summary.escalation_accuracy, 4),
            "claims_precision": round(micro.precision, 4),
            "claims_recall": round(micro.recall, 4),
            "claims_exact_rate": round(summary.claims_exact_rate, 4),
            "reply_quality": round(summary.reply_quality, 4),
            "retrieval_recall_at_3": round(summary.retrieval_recall_at_3, 4),
            "retrieval_by_language": {
                lang: {"hits": h, "total": n}
                for lang, (h, n) in summary.retrieval_by_language.items()
            },
            "retrieval_misses": summary.retrieval_misses,
            "forbidden_violations": summary.forbidden_violations,
            "avg_latency_seconds": round(summary.avg_latency_seconds, 2),
            "p95_latency_seconds": round(summary.p95_latency_seconds, 2),
            "action_accuracy_by_tag": {
                tag: {"correct": correct, "total": count}
                for tag, (correct, count) in summary.action_accuracy_by_tag.items()
            },
            "claims": {
                name: {
                    "precision": round(s.precision, 4),
                    "recall": round(s.recall, 4),
                    "true_positive": s.true_positive,
                    "false_positive": s.false_positive,
                    "false_negative": s.false_negative,
                }
                for name, s in summary.claims.items()
            },
            "failures": summary.failures,
            "fallback_cases": summary.fallback_cases,
        },
        "cases": [
            {
                "case_id": r.case_id,
                "tags": list(case_map[r.case_id].tags),
                "description": case_map[r.case_id].description,
                "succeeded": r.succeeded,
                "elapsed_seconds": round(r.elapsed_seconds, 2),
                "expected_category": case_map[r.case_id].expected_category,
                "actual_category": r.triage_category,
                "category_correct": r.category_correct,
                "expected_action": case_map[r.case_id].expected_action,
                "actual_action": r.final_action,
                "action_correct": r.action_correct,
                "expected_refund": case_map[r.case_id].expected_refund,
                "actual_refund": r.refund_amount,
                "refund_correct": r.refund_correct,
                "escalation_reason": r.escalation_reason,
                "escalation_correct": r.escalation_correct,
                "invented_claims": sorted(r.claims_false_positive),
                "missed_claims": sorted(r.claims_false_negative),
                "reply_quality": r.reply_quality,
                "forbidden_hits": list(r.forbidden_hits),
                "fallback_steps": list(r.fallback_steps),
                "retrieval_hit": r.retrieval_hit,
                "retrieved_chunk_ids": r.retrieved_chunk_ids,
                "final_response": r.final_response,
                "error": r.error,
            }
            for r in results
        ],
    }
    Path(path).write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"Report saved to {path}")
