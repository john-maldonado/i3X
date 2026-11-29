"""PostgreSQL provider lifecycle foundation.

Event operations intentionally remain unadvertised until their phase-specific
implementations and conformance tests are complete.
"""

import asyncio
import os
from typing import Any, Mapping, Optional

from psycopg_pool import ConnectionPool

from ..event_interface import (
    EventProviderCapabilities,
    EventProviderConfigurationError,
    I3XEventProvider,
)


class PostgresEventProvider(I3XEventProvider):
    provider_name = "postgres"

    def __init__(self, config: Mapping[str, Any]):
        self._dsn_env = str(config.get("dsn_env", "I3X_EVENTS_DATABASE_URL"))
        self._min_pool_size = int(config.get("min_pool_size", 1))
        self._max_pool_size = int(config.get("max_pool_size", 4))
        self._open_timeout = float(config.get("open_timeout_seconds", 10))
        if not self._dsn_env:
            raise ValueError("PostgreSQL event provider dsn_env must not be empty")
        if self._min_pool_size < 0 or self._max_pool_size < 1:
            raise ValueError("PostgreSQL event provider pool sizes must be non-negative")
        if self._min_pool_size > self._max_pool_size:
            raise ValueError("min_pool_size must not exceed max_pool_size")
        if self._open_timeout <= 0:
            raise ValueError("open_timeout_seconds must be positive")

        self._pool: Optional[ConnectionPool] = None
        self._stream_id: Optional[str] = None

    @property
    def capabilities(self) -> EventProviderCapabilities:
        # Phase 1 provides lifecycle and schema verification only. The v0.4
        # extension has mandatory baseline operations, so it must remain absent
        # from /info until those operations are all implemented.
        return EventProviderCapabilities(baseline=False)

    async def start(self) -> None:
        await asyncio.to_thread(self._start_sync)

    def _start_sync(self) -> None:
        if self._pool is not None:
            return

        dsn = os.environ.get(self._dsn_env)
        if not dsn:
            raise EventProviderConfigurationError(
                f"Event provider database URL is not set in environment variable {self._dsn_env}"
            )

        pool = ConnectionPool(
            conninfo=dsn,
            min_size=self._min_pool_size,
            max_size=self._max_pool_size,
            open=False,
            kwargs={"autocommit": True},
        )
        try:
            pool.open(wait=True, timeout=self._open_timeout)
            with pool.connection() as connection:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT to_regclass('i3x_events.stream_head')::text")
                    relation = cursor.fetchone()
                    if relation is None or relation[0] is None:
                        raise EventProviderConfigurationError(
                            "Industrial event database migration 001_initial.sql has not been applied"
                        )
                    cursor.execute(
                        "SELECT stream_id::text FROM i3x_events.stream_head WHERE singleton = true"
                    )
                    stream = cursor.fetchone()
                    if stream is None:
                        raise EventProviderConfigurationError(
                            "Industrial event stream_head singleton is missing"
                        )
            self._pool = pool
            self._stream_id = stream[0]
        except Exception:
            pool.close()
            raise

    async def stop(self) -> None:
        await asyncio.to_thread(self._stop_sync)

    def _stop_sync(self) -> None:
        pool, self._pool = self._pool, None
        self._stream_id = None
        if pool is not None:
            pool.close()

    async def health(self) -> Mapping[str, Any]:
        return await asyncio.to_thread(self._health_sync)

    def _health_sync(self) -> Mapping[str, Any]:
        if self._pool is None:
            return {"provider": self.provider_name, "ready": False}
        with self._pool.connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                row = cursor.fetchone()
        return {
            "provider": self.provider_name,
            "ready": row == (1,),
            "streamId": self._stream_id,
        }
