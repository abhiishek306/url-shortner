import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.responses import Response
from pydantic import ValidationError
from redis.exceptions import RedisError
from starlette.requests import Request

from app.api import routes
from app.core.client_ip import get_client_ip
from app.middleware.rate_limiter import RateLimitMiddleware
from app.schemas.url import CreateShortURLRequest, RedirectCachePayload
from app.services import analytics_service


@pytest.mark.asyncio
async def test_demo_auth_is_disabled_outside_development(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(routes.settings, "environment", "production")

    with pytest.raises(routes.HTTPException) as error:
        await routes.issue_token(
            SimpleNamespace(username="1", password="ignored"),
            object(),
        )

    assert error.value.status_code == 404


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


def test_client_ip_uses_the_value_appended_by_the_proxy() -> None:
    assert get_client_ip(make_request()) == "203.0.113.9"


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
