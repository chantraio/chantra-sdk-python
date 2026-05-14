import threading
import time

from chantra_sdk import Client, VisibilityPrivate, new_message


def main() -> None:
    client = Client()

    channel_name = f"private-example-{int(time.time())}"
    channel = client.create_channel(VisibilityPrivate, channel_name)
    print(f"private channel created: id={channel['id']} url={channel['url']}")

    client.send_message(channel, new_message("hello from private channel"))

    if not channel.get("readKey"):
        raise RuntimeError("channel read key is empty")

    done = {"value": False}

    def timeout():
        time.sleep(30)
        done["value"] = True

    timer = threading.Thread(target=timeout, daemon=True)
    timer.start()

    def handler(message):
        print(f"received private message: id={message['id']} payload={message['payload']}")
        done["value"] = True

    client.listen(channel, handler, stop_event=lambda: done["value"])


if __name__ == "__main__":
    main()
