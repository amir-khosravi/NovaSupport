"""
Render evaluation reports (JSON from novasupport.evaluation.report) as Markdown.

Used by the LLM evaluation workflow to write the GitHub job summary:
    python scripts/eval_summary.py evaluation_report_no_db.json evaluation_report_full.json
Missing files are skipped, so a run that crashed early still gets a summary.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path


def _pct(value: float) -> str:
    return f"{value:.0%}"


def render(path: Path) -> str:
    report = json.loads(path.read_text())
    s = report["summary"]
    lines = [
        f"### {path.name}",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Cases completed | {s['succeeded']}/{s['total']} ({_pct(s['completion_rate'])}) |",
        f"| Triage accuracy | {_pct(s['triage_accuracy'])} |",
        f"| Action accuracy | {_pct(s['action_accuracy'])} |",
        f"| Response quality | {_pct(s['avg_response_quality'])} |",
        f"| Average latency | {s['avg_latency_seconds']} s |",
        "",
        "| Case | Category (expected → actual) | Action (expected → actual) |",
        "| --- | --- | --- |",
    ]
    for c in report["cases"]:
        cat = "✅" if c["category_correct"] else "❌"
        act = "✅" if c["action_correct"] else "❌"
        lines.append(
            f"| {c['case_id']} | {cat} {c['expected_category']} → {c['actual_category']} "
            f"| {act} {c['expected_action']} → {c['actual_action']} |"
        )
    return "\n".join(lines) + "\n"


def main(paths: list[str]) -> None:
    print("## LLM evaluation\n")
    found = False
    for p in map(Path, paths):
        if p.exists():
            found = True
            print(render(p))
    if not found:
        print("No evaluation report was written; see the job log.")


if __name__ == "__main__":
    main(sys.argv[1:])
