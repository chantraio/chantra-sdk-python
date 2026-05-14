from __future__ import annotations

import json
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable

DEFAULT_BASE_URL = "https://api.chantra.io"
VisibilityPublic = "public"
VisibilityPrivate = "private"


class ChantraAPIError(Exception):
    def __init__(self, status_code: int, code: str, message: str = ""):
        self.status_code = status_code
        self.code = code
        self.message = message
        if message:
            super().__init__(f"chantra API error: status={status_code} code={code} message={message}")
        else:
            super().__init__(f"chantra API error: status={status_code} code={code}")


@dataclass
class Client:
    base_url: str = DEFAULT_BASE_URL
    keepalive_timeout_seconds: float = 5.0
    reconnect_delay_seconds: float = 1.0
    request_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        self.base_url = self.base_url.strip().rstrip("/")
        if self.keepalive_timeout_seconds <= 0:
            self.keepalive_timeout_seconds = 5.0
        if self.reconnect_delay_seconds <= 0:
            self.reconnect_delay_seconds = 1.0
        if self.request_timeout_seconds <= 0:
            self.request_timeout_seconds = 30.0

    def create_channel(self, visibility: str, name: str, description: str | None = None, default_ttl_seconds: int | None = None) -> dict[str, Any]:
        visibility = visibility.strip()
        name = name.strip()
        if visibility not in (VisibilityPublic, VisibilityPrivate):
            raise ValueError('chantra: invalid input: visibility must be "public" or "private"')
        if not name:
            raise ValueError("chantra: invalid input: channel name is required")

        body: dict[str, Any] = {"name": name, "visibility": visibility}
        if description is not None:
            body["description"] = description
        if default_ttl_seconds is not None:
            body["default_ttl_seconds"] = default_ttl_seconds

        data = self._request_json(
            "POST",
            f"{self.base_url}/v1/channels",
            body=body,
            expected_status=201,
        )
        return self._to_channel(data)

    def send_message(self, channel: dict[str, Any], message: dict[str, Any]) -> dict[str, Any]:
        if not channel or not str(channel.get("id", "")).strip() or not str(channel.get("publishKey", "")).strip():
            raise ValueError("chantra: invalid input: channel with id and publishKey is required")
        if not message or not str(message.get("payload", "")).strip():
            raise ValueError("chantra: invalid input: message payload is required")

        body: dict[str, Any] = {
            "payload": message["payload"],
            "metadata": message.get("metadata"),
        }
        if message.get("ttlSeconds") is not None:
            body["ttl_seconds"] = message["ttlSeconds"]

        data = self._request_json(
            "POST",
            f"{self.base_url}/v1/channels/{urllib.parse.quote(channel['id'], safe='')}/publish",
            body=body,
            headers={"X-Publish-Token": channel["publishKey"]},
            expected_status=201,
        )
        out = dict(message)
        out["id"] = data.get("id")
        out["channelId"] = channel["id"]
        return out

    def listen(
        self,
        channel: dict[str, Any],
        handler: Callable[[dict[str, Any]], None],
        *,
        stop_event: Callable[[], bool] | None = None,
    ) -> None:
        if not channel or not str(channel.get("url", "")).strip():
            raise ValueError("chantra: invalid input: channel with url is required")
        if not callable(handler):
            raise ValueError("chantra: invalid input: handler is required")

        last_event_id = ""
        while True:
            if stop_event and stop_event():
                return
            try:
                self._listen_once(channel, handler, last_event_id, stop_event)
            except _ReconnectNeeded as reconnect:
                if reconnect.last_event_id:
                    last_event_id = reconnect.last_event_id
                if stop_event and stop_event():
                    return
                time.sleep(self.reconnect_delay_seconds)
                continue
            return

    def _listen_once(
        self,
        channel: dict[str, Any],
        handler: Callable[[dict[str, Any]], None],
        last_event_id: str,
        stop_event: Callable[[], bool] | None,
    ) -> None:
        headers: dict[str, str] = {}
        if last_event_id:
            headers["Last-Event-ID"] = last_event_id
        if channel.get("visibility") == VisibilityPrivate and str(channel.get("readKey", "")).strip():
            headers["X-Read-Token"] = channel["readKey"]

        req = urllib.request.Request(channel["url"], method="GET", headers=headers)
        current_last_event_id = last_event_id
        try:
            with urllib.request.urlopen(req, timeout=self.keepalive_timeout_seconds) as resp:
                if resp.status != 200:
                    raise self._decode_http_error(resp.status, resp.read())

                event = _SSEEvent()
                while True:
                    if stop_event and stop_event():
                        return
                    try:
                        line = resp.readline()
                    except socket.timeout:
                        raise _ReconnectNeeded(current_last_event_id)
                    if not line:
                        raise _ReconnectNeeded(current_last_event_id)
                    raw = line.decode("utf-8", errors="replace").rstrip("\r\n")
                    if raw == "":
                        if event.has_data:
                            if event.id:
                                current_last_event_id = event.id
                            if event.event_type == "message":
                                handler(_parse_message_event(event.data))
                        event = _SSEEvent()
                        continue
                    if raw.startswith(":"):
                        continue
                    if raw.startswith("id:"):
                        event.id = raw[3:].strip()
                        if event.id:
                            current_last_event_id = event.id
                        event.has_data = True
                        continue
                    if raw.startswith("event:"):
                        event.event_type = raw[6:].strip()
                        event.has_data = True
                        continue
                    if raw.startswith("data:"):
                        payload = raw[5:].strip()
                        event.data = payload if not event.data else f"{event.data}\n{payload}"
                        event.has_data = True
        except urllib.error.HTTPError as err:
            raise self._decode_http_error(err.code, err.read()) from err
        except urllib.error.URLError as err:
            raise _ReconnectNeeded(current_last_event_id) from err

    def _request_json(
        self,
        method: str,
        url: str,
        *,
        body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        expected_status: int = 200,
    ) -> dict[str, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req_headers = {"Content-Type": "application/json"}
        if headers:
            req_headers.update(headers)
        req = urllib.request.Request(url, method=method, data=data, headers=req_headers)

        try:
            with urllib.request.urlopen(req, timeout=self.request_timeout_seconds) as resp:
                payload = resp.read()
                if resp.status != expected_status:
                    raise self._decode_http_error(resp.status, payload)
                if not payload:
                    return {}
                return json.loads(payload.decode("utf-8"))
        except urllib.error.HTTPError as err:
            raise self._decode_http_error(err.code, err.read()) from err

    @staticmethod
    def _decode_http_error(status: int, payload: bytes) -> ChantraAPIError:
        code = "http_error"
        message = payload.decode("utf-8", errors="replace").strip()
        try:
            data = json.loads(payload.decode("utf-8"))
            if isinstance(data, dict):
                err = data.get("error", {})
                if isinstance(err, dict) and err.get("code"):
                    code = str(err.get("code"))
                    message = str(err.get("message", ""))
        except Exception:
            pass
        return ChantraAPIError(status, code, message)

    @staticmethod
    def _to_channel(data: dict[str, Any]) -> dict[str, Any]:
        channel_url = str(data.get("channel_url", "")).strip()
        if not channel_url:
            raise ValueError("chantra: invalid response: channel_url is empty")
        parsed = urllib.parse.urlparse(channel_url)
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) < 4 or parts[0] != "channel" or parts[1] != "v1":
            raise ValueError(f'chantra: invalid response: unsupported channel_url path "{parsed.path}"')
        visibility = parts[2]
        if visibility not in (VisibilityPublic, VisibilityPrivate):
            raise ValueError(f'chantra: invalid response: unsupported visibility "{visibility}"')
        return {
            "id": parts[3],
            "url": channel_url,
            "visibility": visibility,
            "publishKey": data.get("publish_key"),
            "readKey": data.get("read_key"),
        }

@dataclass
class _SSEEvent:
    id: str = ""
    event_type: str = ""
    data: str = ""
    has_data: bool = False


@dataclass
class _ReconnectNeeded(Exception):
    last_event_id: str = ""


def _parse_message_event(data: str) -> dict[str, Any]:
    try:
        src = json.loads(data)
    except json.JSONDecodeError as err:
        raise ValueError(f"chantra: invalid response: invalid message event: {err}") from err
    return {
        "id": src.get("id"),
        "channelId": src.get("channel_id"),
        "payload": src.get("payload"),
        "metadata": src.get("metadata"),
        "ttlSeconds": src.get("ttl_seconds"),
        "createdAt": src.get("created_at"),
        "expiresAt": src.get("expires_at"),
        "latestMessage": src.get("latest_message_id"),
        "oldestMessage": src.get("oldest_available_message_id"),
        "hasMoreInBatch": bool(src.get("has_more_in_snapshot")),
    }


def new_message(payload: str, metadata: Any = None, ttl_seconds: int | None = None) -> dict[str, Any]:
    return {"payload": payload, "metadata": metadata, "ttlSeconds": ttl_seconds}
