"""PostgreSQL checkpointer for the ticket workflow (ADR 0008)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from novasupport.config.settings import settings


def checkpoint_dsn(url: str | None = None) -> str:
    """The checkpointer uses psycopg, which takes a plain postgresql:// URL."""
    return (url or settings.postgres.url).replace("postgresql+asyncpg://", "postgresql://")


@asynccontextmanager
async def postgres_checkpointer(
    url: str | None = None, max_size: int = 10
) -> AsyncIterator[AsyncPostgresSaver]:
    """Open a connection pool, create the checkpoint tables if needed, and yield the saver."""
    async with AsyncConnectionPool(
        conninfo=checkpoint_dsn(url),
        max_size=max_size,
        open=False,
        # The settings AsyncPostgresSaver expects: autocommit, no server-side prepared
        # statements (safe behind PgBouncer), rows as dicts.
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
    ) as pool:
        saver = AsyncPostgresSaver(pool)  # type: ignore[arg-type]
        await saver.setup()
        yield saver
