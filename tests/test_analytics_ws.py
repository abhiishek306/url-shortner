from types import SimpleNamespace

import pytest
from starlette.websockets import WebSocketDisconnect

from app.ws import analytics_ws as analytics_ws_module


class FakePubSub:
    def __init__(self) -> None:
        self.subscribed_channel: str | None = None
        self.unsubscribed_channel: str | None = None
        self.closed = False

    async def subscribe(self, channel: str) -> None:
        self.subscribed_channel = channel

    async def get_message(self, **_: object) -> None:
        raise WebSocketDisconnect(code=1000)

    async def unsubscribe(self, channel: str) -> None:
        self.unsubscribed_channel = channel

    async def close(self) -> None:
        self.closed = True


class FakeWebSocket:
    def __init__(self, subprotocols: list[str]) -> None:
        self.scope = {"subprotocols": subprotocols}
        self.query_params = {"token": "query-token"}
        self.app = SimpleNamespace(
            state=SimpleNamespace(redis=SimpleNamespace(pubsub=FakePubSub))
        )
        self.accepted_subprotocol: str | None = None
        self.closed: tuple[int, str] | None = None

    async def close(self, code: int, reason: str) -> None:
        self.closed = (code, reason)

    async def accept(self, subprotocol: str) -> None:
        self.accepted_subprotocol = subprotocol


@pytest.mark.asyncio
async def test_websocket_auth_uses_bearer_subprotocol(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pubsub = FakePubSub()
    websocket = FakeWebSocket(["bearer", "subprotocol-token"])
    websocket.app.state.redis.pubsub = lambda: pubsub
    observed_tokens: list[str] = []

    def decode_token(token: str) -> int:
        observed_tokens.append(token)
        return 7

    monkeypatch.setattr(analytics_ws_module, "get_user_id_from_token", decode_token)

    await analytics_ws_module.analytics_ws(websocket, user_id=7)

    assert observed_tokens == ["subprotocol-token"]
    assert websocket.accepted_subprotocol == "bearer"
    assert websocket.closed is None
    assert pubsub.subscribed_channel == f"{analytics_ws_module.settings.redis_pubsub_prefix}7"
    assert pubsub.unsubscribed_channel == pubsub.subscribed_channel
    assert pubsub.closed


@pytest.mark.asyncio
async def test_websocket_rejects_query_token_without_subprotocol() -> None:
    websocket = FakeWebSocket([])

    await analytics_ws_module.analytics_ws(websocket, user_id=7)

    assert websocket.accepted_subprotocol is None
    assert websocket.closed == (1008, "Missing bearer token")
