# chantra-sdk-python

Python SDK for [Chantra](https://chantra.io).

## Install

```bash
pip install chantra-sdk-python
```

## Quick start

```python
from chantra_sdk import Client, VisibilityPublic, new_message

client = Client()
channel = client.create_channel(VisibilityPublic, "my-new-channel")
client.send_message(channel, new_message("Hello world"))

done = {"value": False}

def handler(message):
    print(message["payload"])
    done["value"] = True

client.listen(channel, handler, stop_event=lambda: done["value"])
```

## Self-hosted Chantra

```python
client = Client(base_url="https://api.my-chantra-instance.io")
```

## Notes

- Channel creation and message publish use Chantra REST API.
- Message reads use channel SSE URLs returned by channel creation.
- Listener automatically reconnects and sends `Last-Event-ID`.
- Private channel listen requests send `X-Read-Token` when `channel["readKey"]` is present.

## Examples

```bash
python3 ./examples/public_channel/main.py
python3 ./examples/private_channel/main.py
```
