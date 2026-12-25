import asyncio
from types import SimpleNamespace

import pytest
from fastapi import FastAPI

from app import main


@pytest.mark.asyncio
async def test_lifespan_starts_and_stops_managed_analytics_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class FakeRedis:
        def __init__(self) -> None:
            self.closed = False

        async def aclose(self) -> None:
            self.closed = True

    redis = FakeRedis()
    worker_started = asyncio.Event()
    worker_stopped = asyncio.Event()
    database_disposed = asyncio.Event()

    async def wait_for_cancellation(redis_client: object, consumer_name: str) -> None:
        assert redis_client is redis
        assert consumer_name.startswith("api-")
        worker_started.set()
        try:
            await asyncio.Event().wait()
        finally:
            worker_stopped.set()

    async def dispose_database() -> None:
        database_disposed.set()

    monkeypatch.setattr(main.settings, "environment", "development")
    monkeypatch.setattr(main.settings, "run_analytics_worker", True)
    monkeypatch.setattr(main, "create_redis_client", lambda: redis)
    monkeypatch.setattr(main, "_run_managed_analytics_worker", wait_for_cancellation)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=dispose_database))

    async with main.lifespan(FastAPI()):
        await asyncio.wait_for(worker_started.wait(), timeout=1)
        assert not redis.closed
        assert not database_disposed.is_set()

    assert worker_stopped.is_set()
    assert redis.closed
    assert database_disposed.is_set()
