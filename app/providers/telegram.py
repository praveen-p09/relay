import httpx

from app.providers.base import Message, Rejected, Result, Retry, Sent


class TelegramProvider:
    def __init__(self, client: httpx.AsyncClient, token: str, api_base: str) -> None:
        self._client = client
        # The URL contains the bot token, so never log it or put it in an error.
        self._url = f"{api_base}/bot{token}/sendMessage"

    async def send(self, message: Message) -> Result:
        payload = {"chat_id": message.recipient, "text": message.body}
        if message.parse_mode:
            payload["parse_mode"] = message.parse_mode
        try:
            response = await self._client.post(self._url, json=payload)
        except httpx.TimeoutException:
            # Telegram may or may not have delivered it. Retrying risks a duplicate;
            # not retrying risks losing it. Relay chooses the duplicate.
            return Retry("provider_timeout")
        except httpx.TransportError:
            return Retry("provider_unreachable")
        return _classify(response)


def _classify(response: httpx.Response) -> Result:
    try:
        data = response.json()
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}

    if response.is_success:
        message_id = (data.get("result") or {}).get("message_id")
        return Sent(str(message_id) if message_id is not None else None)

    code = response.status_code
    if code == 429:
        return Retry("rate_limited", (data.get("parameters") or {}).get("retry_after"))
    if code == 403:
        return Rejected("recipient_blocked")
    if code == 400:
        if "chat not found" in str(data.get("description", "")).lower():
            return Rejected("recipient_not_found")
        return Rejected("invalid_message")
    if code in (401, 404):
        # A wrong bot token is our mistake, not the message's. Retry so a fix can save it.
        return Retry("provider_auth")
    return Retry("provider_error")
