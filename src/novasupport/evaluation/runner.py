"""
Evaluation runner.

Runs a batch of EvalCases through the full LangGraph workflow, with every step running
in this process exactly as it does in a ticket worker (ADR 0008): real Claude calls,
real MCP lookups, real Qdrant search. Kafka is not involved, because the evaluation
measures the workflow, not the message transport.

Usage:
    import asyncio
    from novasupport.evaluation.runner import EvalRunner
    from novasupport.evaluation.dataset import EVAL_DATASET

    async def main():
        async with EvalRunner() as runner:
            results = await runner.run(EVAL_DATASET, concurrency=4)

    asyncio.run(main())
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING

from langchain_core.runnables import RunnableConfig

from novasupport.config.settings import settings
from novasupport.evaluation.metrics import EvalResult
from novasupport.orchestrator.graph import WorkflowContext, build_graph
from novasupport.orchestrator.steps import InProcessStepRunner
from novasupport.streaming.schemas import new_id
from novasupport.worker.handlers import registry

if TYPE_CHECKING:
    from novasupport.evaluation.dataset import EvalCase

logger = logging.getLogger(__name__)

# How long to wait for a single case to complete before marking it as a timeout
CASE_TIMEOUT_SECONDS = 90.0


class EvalRunner:
    """
    Runs evaluation cases through the workflow.

    Lifecycle:
        async with EvalRunner() as runner:
            results = await runner.run(cases)
    """

    def __init__(self, case_timeout: float = CASE_TIMEOUT_SECONDS) -> None:
        self._case_timeout = case_timeout
        self._ctx = WorkflowContext(
            steps=InProcessStepRunner(registry, timeout=settings.worker.task_timeout_seconds)
        )
        self._graph = build_graph()

    async def __aenter__(self) -> EvalRunner:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def _run_case(self, case: EvalCase) -> EvalResult:
        """Run a single EvalCase through the graph and return an EvalResult."""
        workflow_id = new_id()
        initial_state = {
            "workflow_id": workflow_id,
            "ticket_id": f"EVAL-TKT-{case.case_id}",
            "customer_id": case.customer_id,
            "order_id": case.order_id,
            "message": case.message,
            "language": case.language,
        }

        config: RunnableConfig = {"configurable": {"ctx": self._ctx}}

        t0 = time.monotonic()
        try:
            final = await asyncio.wait_for(
                self._graph.ainvoke(initial_state, config=config),
                timeout=self._case_timeout,
            )
            elapsed = time.monotonic() - t0
            logger.info(
                "Case %-10s  done  %.1fs  category=%s  action=%s",
                case.case_id,
                elapsed,
                final.get("triage_category", "?"),
                final.get("final_action", "?"),
            )
            return EvalResult(
                case_id=case.case_id,
                elapsed_seconds=elapsed,
                final_state=dict(final),
            )
        except TimeoutError:
            elapsed = time.monotonic() - t0
            logger.warning("Case %s TIMED OUT after %.1fs", case.case_id, elapsed)
            return EvalResult(
                case_id=case.case_id,
                elapsed_seconds=elapsed,
                final_state={},
                error=f"Timeout after {self._case_timeout}s",
            )
        except Exception as exc:
            elapsed = time.monotonic() - t0
            logger.error("Case %s FAILED: %s", case.case_id, exc, exc_info=True)
            return EvalResult(
                case_id=case.case_id,
                elapsed_seconds=elapsed,
                final_state={},
                error=str(exc),
            )

    async def run(
        self,
        cases: list[EvalCase],
        *,
        concurrency: int = 1,
    ) -> list[EvalResult]:
        """
        Run all cases and return results in the same order.

        concurrency=1 : sequential (stable, default)
        concurrency>1 : N cases run simultaneously (faster, requires more workers)
        """
        if concurrency == 1:
            results = []
            for case in cases:
                logger.info(
                    "Running case %s: %s", case.case_id, case.description or case.message[:50]
                )
                result = await self._run_case(case)
                results.append(result)
            return results

        # Semaphore-bounded concurrency
        sem = asyncio.Semaphore(concurrency)

        async def _guarded(case: EvalCase) -> EvalResult:
            async with sem:
                return await self._run_case(case)

        return list(await asyncio.gather(*[_guarded(c) for c in cases]))
