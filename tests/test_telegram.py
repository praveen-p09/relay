from uuid import uuid4

import httpx
import pytest

from app.providers.base import Message, Rejected, Retry, Sent
from app.providers.telegram import TelegramProvider

MESSAGE = Message(uuid4(), uuid4(), "123", None, "*hi*", "MarkdownV2", "normal")


async def send(handler):
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
        return await TelegramProvider(http, "TOKEN", "https://tg.test").send(MESSAGE)


async def test_success_sends_expected_request():
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(200, json={"ok": True, "result": {"message_id": 42}})

    assert await send(handler) == Sent("42")
    assert str(seen[0].url) == "https://tg.test/botTOKEN/sendMessage"
    assert b'"parse_mode":"MarkdownV2"' in seen[0].content.replace(b" ", b"")


@pytest.mark.parametrize(
    ("code", "body", "expected"),
    [
        (429, {"parameters": {"retry_after": 17}}, Retry("rate_limited", 17)),
        (403, {"description": "Forbidden: bot was blocked"}, Rejected("recipient_blocked")),
        (400, {"description": "Bad Request: chat not found"}, Rejected("recipient_not_found")),
        (400, {"description": "can't parse entities"}, Rejected("invalid_message")),
        (401, {}, Retry("provider_auth")),
        (502, None, Retry("provider_error")),
    ],
)
async def test_errors_are_classified(code, body, expected):
    def handler(request):
        return httpx.Response(code, json=body) if body is not None else httpx.Response(code)

    assert await send(handler) == expected


@pytest.mark.parametrize(
    ("error", "code"),
    [(httpx.ReadTimeout, "provider_timeout"), (httpx.ConnectError, "provider_unreachable")],
)
async def test_network_errors_are_retried(error, code):
    def handler(request):
        raise error("boom")

    assert await send(handler) == Retry(code)
