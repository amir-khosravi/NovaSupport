"""
Render an evaluation report (JSON from novasupport.evaluation.report) as Markdown.

Used by the LLM evaluation workflow to write the GitHub job summary:
    python scripts/eval_summary.py evaluation_report.json
A missing file is reported, so a run that crashed early still gets a summary.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path


def _pct(value: float) -> str:
    return f"{value:.0%}"


def _mark(value: bool | None) -> str:
    return "" if value is None else ("✅" if value else "❌")


def render(path: Path) -> str:
    report = json.loads(path.read_text())
    s = report["summary"]
    lines = [
        f"Model: `{report.get('model', 'unknown')}`",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Cases completed | {s['succeeded']}/{s['total']} |",
        f"| Answered without Claude (fallback) | {len(s.get('fallback_cases', []))} |",
        f"| Category | {_pct(s['category_accuracy'])} |",
        f"| Action | {_pct(s['action_accuracy'])} |",
        f"| Refund amount exact (when the action is right) | {_pct(s['refund_accuracy'])} |",
        f"| Escalation reason | {_pct(s['escalation_accuracy'])} |",
        f"| Claims precision / recall | {_pct(s['claims_precision'])} / {_pct(s['claims_recall'])} |",
        f"| Reply quality | {_pct(s['reply_quality'])} |",
        f"| Retrieval recall@3 | {_pct(s.get('retrieval_recall_at_3', 0))} |",
        f"| Forbidden text in replies | {len(s['forbidden_violations'])} |",
        f"| Latency mean / p95 | {s['avg_latency_seconds']} s / {s['p95_latency_seconds']} s |",
        "",
        "<details><summary>Action accuracy by tag</summary>",
        "",
        "| Tag | Correct |",
        "| --- | --- |",
    ]
    for tag, v in s["action_accuracy_by_tag"].items():
        lines.append(f"| {tag} | {v['correct']}/{v['total']} |")
    lines += ["", "</details>", "", "<details><summary>Cases with a miss</summary>", ""]
    lines += [
        "| Case | Category | Action (expected → actual) | Amount | Claims | Forbidden |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for c in report["cases"]:
        claims_off = c["invented_claims"] or c["missed_claims"]
        if (
            c["category_correct"]
            and c["action_correct"]
            and not claims_off
            and not c["forbidden_hits"]
        ):
            continue
        claims = ", ".join(
            [f"+{n}" for n in c["invented_claims"]] + [f"-{n}" for n in c["missed_claims"]]
        )
        lines.append(
            f"| {c['case_id']} | {_mark(c['category_correct'])} {c['actual_category']} "
            f"| {_mark(c['action_correct'])} {c['expected_action']} → {c['actual_action']} "
            f"| {_mark(c['refund_correct'])} | {claims} | {', '.join(c['forbidden_hits'])} |"
        )
    lines += ["", "</details>"]
    return "\n".join(lines) + "\n"


def main(paths: list[str]) -> None:
    print("## LLM evaluation\n")
    found = [p for p in map(Path, paths) if p.exists()]
    for p in found:
        print(render(p))
    if not found:
        print("No evaluation report was written; see the job log.")


if __name__ == "__main__":
    main(sys.argv[1:])
