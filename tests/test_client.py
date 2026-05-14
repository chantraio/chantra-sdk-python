import socket
import threading
import time
import unittest
from unittest import mock

from chantra_sdk import Client, VisibilityPrivate, VisibilityPublic, new_message


class ClientTests(unittest.TestCase):
    def test_create_channel(self):
        client = Client(base_url="https://api.test")
        with mock.patch("urllib.request.urlopen", return_value=FakeHTTPResponse(201, b'{"channel_url":"https://api.test/channel/v1/public/abc-123","publish_key":"pub-key"}')):
            channel = client.create_channel(VisibilityPublic, "test")
        self.assertEqual(channel["id"], "abc-123")
        self.assertEqual(channel["publishKey"], "pub-key")

    def test_send_message(self):
        client = Client(base_url="https://api.test")
        with mock.patch("urllib.request.urlopen", return_value=FakeHTTPResponse(201, b'{"id":"msg-1"}')):
            out = client.send_message(
                {"id": "ch-1", "url": "https://api.test/channel/v1/public/ch-1", "visibility": VisibilityPublic, "publishKey": "pub-token"},
                new_message("hello"),
            )
        self.assertEqual(out["id"], "msg-1")
        self.assertEqual(out["payload"], "hello")
        self.assertEqual(out["channelId"], "ch-1")

    def test_listen_reconnects_with_last_event_id(self):
        calls = {"count": 0}
        last_headers = []

        def fake_urlopen(req, timeout):
            calls["count"] += 1
            last_headers.append(dict(req.header_items()))
            if calls["count"] == 1:
                return FakeSSEStream([b'id: msg-1\n', b'event: message\n', b'data: {"id":"msg-1","channel_id":"c1","payload":"one"}\n', b'\n'])
            return FakeSSEStream([b'id: msg-2\n', b'event: message\n', b'data: {"id":"msg-2","channel_id":"c1","payload":"two"}\n', b'\n'])

        client = Client(keepalive_timeout_seconds=0.2, reconnect_delay_seconds=0.01)
        stop = {"value": False}
        received = []

        def handler(message):
            received.append(message["payload"])
            if message["payload"] == "two":
                stop["value"] = True

        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            client.listen(
                {"id": "c1", "url": "https://api.test/channel/v1/public/c1", "visibility": VisibilityPublic},
                handler,
                stop_event=lambda: stop["value"],
            )

        self.assertGreaterEqual(calls["count"], 2)
        self.assertEqual(last_headers[1].get("Last-event-id"), "msg-1")
        self.assertIn("two", received)

    def test_listen_private_sends_read_token(self):
        captured = {"headers": None}

        def fake_urlopen(req, timeout):
            captured["headers"] = dict(req.header_items())
            return FakeTimeoutSSEStream()

        client = Client(keepalive_timeout_seconds=0.05, reconnect_delay_seconds=0.01)
        stop = {"value": False}

        def stopper():
            return stop["value"]

        def turn_off():
            time.sleep(0.08)
            stop["value"] = True

        t = threading.Thread(target=turn_off)
        t.start()
        with mock.patch("urllib.request.urlopen", side_effect=fake_urlopen):
            client.listen(
                {"id": "c1", "url": "https://api.test/channel/v1/private/c1", "visibility": VisibilityPrivate, "readKey": "read-secret"},
                lambda _message: None,
                stop_event=stopper,
            )
        t.join()
        self.assertEqual(captured["headers"].get("X-read-token"), "read-secret")


class FakeHTTPResponse:
    def __init__(self, status, payload):
        self.status = status
        self._payload = payload

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeSSEStream:
    def __init__(self, lines):
        self.status = 200
        self._lines = list(lines)

    def readline(self):
        if not self._lines:
            return b""
        return self._lines.pop(0)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeTimeoutSSEStream:
    status = 200

    def readline(self):
        raise socket.timeout()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


if __name__ == "__main__":
    unittest.main()
