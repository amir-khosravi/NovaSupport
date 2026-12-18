"""
The PostgreSQL checkpointer keeps a ticket's progress across a worker restart.

Requires: docker compose up -d postgres
"""

from __future__ import annotations

from collections import Counter

import pytest

from novasupport.ticket_worker.checkpointer import postgres_checkpointer
from tests.unit.test_ticket_worker import Crash, _registry, _ticket, _worker


async def test_a_ticket_resumes_after_the_worker_restarts() -> None:
    ticket = _ticket()
    calls: Counter = Counter()

    # First process: crashes while searching the policy. Its pool is closed on the way out.
    with pytest.raises(Crash):
        async with postgres_checkpointer() as saver:
            await _worker(saver, _registry(calls, crash_on="retrieve_policy")).handle_ticket(ticket)

    # Second process: a fresh pool and graph, same database.
    async with postgres_checkpointer() as saver:
        final = await _worker(saver, _registry(calls)).handle_ticket(ticket)

    assert final["completed"] is True
    assert final["final_action"] == "refund_shipping_fee"
    assert calls["triage_ticket"] == 1, "steps saved before the crash must not run again"
    assert calls["retrieve_policy"] == 2


async def test_setup_is_safe_to_run_on_every_start() -> None:
    async with postgres_checkpointer():
        pass
    async with postgres_checkpointer():
        pass
