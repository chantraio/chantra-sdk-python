import time

from chantra_sdk import Client, VisibilityPublic, new_message


def main() -> None:
    client = Client()

    channel_name = f"example-{int(time.time())}"
    channel = client.create_channel(VisibilityPublic, channel_name)
    print(f"channel created: id={channel['id']} url={channel['url']}")

    client.send_message(channel, new_message("hello from chantra-sdk-python public example"))

    done = {"value": False}

    def handler(message):
        print(f"received message: id={message['id']} payload={message['payload']}")
        done["value"] = True

    client.listen(channel, handler, stop_event=lambda: done["value"])


if __name__ == "__main__":
    main()
