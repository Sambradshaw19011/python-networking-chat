"""Interactive TCP chat client."""
import argparse
import socket
import threading
from time import monotonic

from protocol import (
    BUFFER_SIZE, DEFAULT_HOST, DEFAULT_PORT, MessageDecoder, close_socket,
    encode_message, validate_endpoint, validate_request, validate_username,
)

HELP = """Type a message to send it to everyone.
/msg USER MESSAGE  Send a private message
/users             Show connected users
/help              Show available commands
/quit              Disconnect from the server"""


def parse_command(text: str) -> dict:
    """Turn a line of terminal input into a validated action."""
    text = text.strip()
    if not text.startswith("/"):
        request = {"type": "broadcast", "message": text}
    elif text == "/help":
        return {"type": "help"}
    elif text == "/users":
        request = {"type": "users"}
    elif text == "/quit":
        request = {"type": "disconnect"}
    elif text.split(maxsplit=1)[0] == "/msg":
        parts = text.split(maxsplit=2)
        if len(parts) < 3:
            raise ValueError("Usage: /msg USER MESSAGE")
        request = {"type": "private", "recipient": parts[1], "message": parts[2]}
    else:
        raise ValueError("Unknown command. Type /help for available commands.")
    validate_request(request)
    return request


def incoming(connection, join_deadline):
    decoder = MessageDecoder()
    while join_deadline is None or monotonic() < join_deadline:
        try:
            data = connection.recv(BUFFER_SIZE)
        except TimeoutError:
            continue
        if not data:
            return
        for message in decoder.feed(data):
            if message is None:
                raise ValueError("Server sent an invalid JSON message.")
            yield message
            # The deadline applies only to the first reply.
            join_deadline = None


def show_message(message):
    kind = message["type"]
    body = message.get("message", "")
    if kind == "broadcast":
        print(f"{message['sender']}: {body}", flush=True)
    elif kind == "private":
        print(f"[Private from {message['sender']}]: {body}", flush=True)
    elif kind == "system":
        print(body, flush=True)
    elif kind == "response":
        if message.get("status") == "error":
            print(f"Error: {body}", flush=True)
        elif message.get("request") == "users":
            print("Connected users: " + ", ".join(message["users"]), flush=True)
        elif message.get("request") in ("private", "disconnect"):
            print(body, flush=True)


def receive_messages(messages, connected, quitting):
    try:
        for message in messages:
            show_message(message)
    except (OSError, ValueError, KeyError, TypeError) as error:
        if not quitting.is_set():
            print(f"Receive error: {error}", flush=True)
    finally:
        connected.clear()
        if not quitting.is_set():
            print("\nServer disconnected. Press Enter to exit.", flush=True)


def run_chat(host, port, username):
    validate_username(username)
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
        connection.settimeout(5)
        connection.connect((host, port))
        connection.settimeout(1)
        connection.sendall(encode_message(dict(type="join", username=username)))
        # Pass the same decoder stream to the thread to keep frames read with the reply.
        messages = incoming(connection, monotonic() + 5)
        reply = next(messages, {})
        if reply.get("type") != "response" or reply.get("request") != "join":
            raise ValueError("Server did not acknowledge the join.")
        if reply.get("status") != "ok":
            raise ValueError(reply.get("message", "Join rejected."))

        print(f"Connected as {username}.\n{HELP}", flush=True)
        connected = threading.Event()
        connected.set()
        quitting = threading.Event()
        # Receive server messages while the main thread waits for keyboard input.
        receiver = threading.Thread(
            target=receive_messages, args=(messages, connected, quitting), daemon=True
        )
        receiver.start()
        try:
            while connected.is_set():
                text = input("> ")
                if not connected.is_set():
                    break
                try:
                    request = parse_command(text)
                except ValueError as error:
                    print(f"Error: {error}")
                    continue
                if request["type"] == "disconnect":
                    break
                if request["type"] == "help":
                    print(HELP, flush=True)
                else:
                    connection.sendall(encode_message(request))
        except (EOFError, KeyboardInterrupt):
            print()
        finally:
            quitting.set()
            try:
                if connected.is_set():
                    connection.sendall(encode_message(dict(type="disconnect")))
                    receiver.join(2)
            finally:
                close_socket(connection)
                receiver.join(1)


def main():
    parser = argparse.ArgumentParser(description="Connect to an IPv4 TCP chat server.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--username")
    args = parser.parse_args()
    try:
        validate_endpoint(args.host, args.port)
        username = args.username if args.username is not None else input("Username: ")
        run_chat(args.host, args.port, username)
    except (EOFError, KeyboardInterrupt):
        print()
    except (OSError, ValueError) as error:
        print(f"Chat error: {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
