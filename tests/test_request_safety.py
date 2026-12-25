import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.responses import Response
from pydantic import ValidationError
from redis.exceptions import RedisError
from starlette.requests import Request

from app.api import routes
from app.core import client_ip
from app.core.client_ip import get_client_ip
from app.middleware.rate_limiter import RateLimitMiddleware
from app.schemas.url import CreateShortURLRequest, RedirectCachePayload
from app.services import analytics_service


@pytest.mark.asyncio
async def test_guest_auth_assigns_server_generated_user_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class GuestDatabase:
        def __init__(self) -> None:
            self.next_id = 40
            self.user: object | None = None

        def add(self, user: object) -> None:
            self.user = user

        async def flush(self) -> None:
            self.next_id += 1
            self.user.id = self.next_id

        async def commit(self) -> None:
            return None

    database = GuestDatabase()
    monkeypatch.setattr(routes, "create_access_token", lambda subject: f"token-{subject}")

    result = await routes.issue_guest_token(database)

    assert result["user_id"] == 41
    assert result["access_token"] == "token-41"
    assert database.user.email.endswith("@example.invalid")


def make_request(path: str = "/api/v1/urls") -> Request:
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": [(b"x-forwarded-for", b"forged, 203.0.113.9")],
        "client": ("127.0.0.1", 8000),
        "server": ("testserver", 80),
    }
    return Request(scope)


def test_client_ip_uses_configured_last_forwarded_value() -> None:
    assert get_client_ip(make_request()) == "203.0.113.9"


def test_client_ip_header_position_is_configurable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_ip.settings, "forwarded_for_ip_position", "first")

    assert get_client_ip(make_request()) == "forged"


@pytest.mark.asyncio
async def test_rate_limiter_fails_open_when_redis_is_unavailable() -> None:
    app = FastAPI()
    observed_ip: list[str] = []

    class UnavailableLimiter:
        async def is_allowed(self, ip_address: str) -> tuple[bool, int, int]:
            observed_ip.append(ip_address)
            raise RedisError("Redis unavailable")

    app.state.rate_limiter = UnavailableLimiter()
    request = make_request()
    request.scope["app"] = app

    async def continue_request(_: Request) -> Response:
        return Response("ok")

    response = await RateLimitMiddleware(app).dispatch(request, continue_request)

    assert response.status_code == 200
    assert observed_ip == ["203.0.113.9"]


@pytest.mark.asyncio
async def test_forwarded_for_diagnostics_log_a_bounded_header(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from app.middleware import rate_limiter

    monkeypatch.setattr(rate_limiter.settings, "log_forwarded_for_header", True)
    app = FastAPI()

    class AllowLimiter:
        async def is_allowed(self, ip_address: str) -> tuple[bool, int, int]:
            return True, 19, 60

    app.state.rate_limiter = AllowLimiter()
    request = make_request()
    request.scope["app"] = app

    async def continue_request(_: Request) -> Response:
        return Response("ok")

    with caplog.at_level("WARNING"):
        await RateLimitMiddleware(app).dispatch(request, continue_request)

    assert "x-forwarded-for='forged, 203.0.113.9'" in caplog.text
    assert caplog.records[-1].levelname == "WARNING"


def test_url_expiration_requires_timezone() -> None:
    with pytest.raises(ValidationError):
        CreateShortURLRequest(
            original_url="https://example.com",
            expires_at="2026-01-01T00:00:00",
        )

    payload = CreateShortURLRequest(
        original_url="https://example.com",
        expires_at="2026-01-01T00:00:00Z",
    )
    assert payload.expires_at is not None
    assert payload.expires_at.utcoffset() is not None


@pytest.mark.asyncio
async def test_analytics_enqueue_uses_trimmed_stream_and_proxy_ip() -> None:
    class StreamRedis:
        def __init__(self) -> None:
            self.stream: str | None = None
            self.fields: dict[str, str] | None = None
            self.options: dict[str, object] = {}

        async def xadd(
            self,
            stream: str,
            fields: dict[str, str],
            **options: object,
        ) -> str:
            self.stream = stream
            self.fields = fields
            self.options = options
            return "1-0"

    redis = StreamRedis()
    await analytics_service.enqueue_click_event(
        short_id="abc",
        url_id=1,
        user_id=2,
        request=make_request("/abc"),
        redis_client=redis,
    )

    assert redis.stream == analytics_service.settings.redis_click_stream
    assert redis.fields is not None
    event = json.loads(redis.fields["payload"])
    assert event["ip_address"] == "203.0.113.9"
    assert redis.options == {
        "maxlen": analytics_service.settings.redis_click_stream_maxlen,
        "approximate": True,
    }


@pytest.mark.asyncio
async def test_redis_analytics_failure_does_not_prevent_redirect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def get_payload(db: object, redis: object, short_id: str):
        return (
            RedirectCachePayload(
                url_id=1,
                user_id=2,
                original_url="https://example.com/",
            ),
            True,
        )

    async def fail_to_enqueue(**_: object) -> str:
        raise RedisError("Redis unavailable")

    monkeypatch.setattr(routes, "get_redirect_payload", get_payload)
    monkeypatch.setattr(routes, "enqueue_click_event", fail_to_enqueue)
    request = make_request("/abc")
    request.scope["app"] = SimpleNamespace(state=SimpleNamespace(redis=object()))

    response = await routes.redirect_short_url("abc", request, object())

    assert response.status_code == 302
    assert response.headers["location"] == "https://example.com/"


@pytest.mark.asyncio
async def test_link_creation_succeeds_when_redis_cache_write_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url = SimpleNamespace(
        id=12,
        user_id=5,
        short_id="abc",
        original_url="https://example.com/",
        created_at=datetime.now(timezone.utc),
        expires_at=None,
        click_count=0,
    )

    async def create_url(*_: object, **__: object) -> SimpleNamespace:
        return url

    class UnavailableRedis:
        async def setex(self, *args: object) -> None:
            raise RedisError("Redis unavailable")

    monkeypatch.setattr(routes, "create_short_url", create_url)
    request = make_request()
    request.scope["app"] = SimpleNamespace(state=SimpleNamespace(redis=UnavailableRedis()))

    response = await routes.create_url(
        CreateShortURLRequest(original_url="https://example.com/"),
        request,
        object(),
        user_id=5,
    )

    assert response.id == url.id
    assert response.short_id == url.short_id


@pytest.mark.asyncio
async def test_production_rejects_placeholder_jwt_secret(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app import main

    monkeypatch.setattr(main.settings, "environment", "production")
    monkeypatch.setattr(main.settings, "jwt_secret_key", "short")

    with pytest.raises(RuntimeError, match="JWT_SECRET_KEY"):
        async with main.lifespan(FastAPI()):
            pass
