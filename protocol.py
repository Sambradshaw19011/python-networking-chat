"""Shared settings and newline-delimited UTF-8 JSON messages."""
import json
import re
import socket
import unicodedata

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 5050
BUFFER_SIZE = 4096
MAX_FRAME_SIZE = 16384
REQUEST_TYPES = ("join", "broadcast", "private", "users", "disconnect")


def message_type(message):
    if not isinstance(message, dict):
        raise ValueError("Expected a JSON object.")
    kind = message.get("type")
    if not isinstance(kind, str) or not kind:
        raise ValueError("Expected a nonempty type field.")
    return kind


def encode_message(message):
    message_type(message)
    frame = json.dumps(message, ensure_ascii=False, allow_nan=False).encode("utf-8") + b"\n"
    if len(frame) > MAX_FRAME_SIZE:
        raise ValueError("Frame exceeds the size limit.")
    return frame


def reject_constant(value):
    raise ValueError(f"Invalid JSON constant: {value}")


class MessageDecoder:
    def __init__(self):
        self.pending = b""

    def feed(self, data):
        # TCP can split a character across reads, so buffer bytes until newline.
        *frames, self.pending = (self.pending + data).split(b"\n")
        for frame in frames:
            if len(frame) >= MAX_FRAME_SIZE:
                raise ValueError("Frame exceeds the size limit.")
            try:
                message = json.loads(frame.decode("utf-8"), parse_constant=reject_constant)
                message_type(message)
            except (ValueError, RecursionError):
                yield None
            else:
                yield message
        if len(self.pending) >= MAX_FRAME_SIZE:
            raise ValueError("Frame exceeds the size limit.")


def validate_username(username):
    if not isinstance(username, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,20}", username):
        raise ValueError("Use 1–20 ASCII letters, digits, underscores or hyphens for a username.")


def validate_request(request):
    kind = message_type(request)
    if kind not in REQUEST_TYPES:
        raise ValueError("Unsupported request type.")
    if kind == "join":
        validate_username(request.get("username"))
    if kind == "private":
        validate_username(request.get("recipient"))
    if kind in ("broadcast", "private"):
        message = request.get("message")
        if not isinstance(message, str) or not message.strip() or len(message) > 1000:
            raise ValueError("Use a nonempty message of at most 1,000 characters.")
        if any(unicodedata.category(char) in {"Cc", "Cs", "Zl", "Zp"} for char in message):
            raise ValueError("Message contains a control character or line separator.")


def validate_endpoint(host, port):
    if not host or any(char.isspace() or not char.isprintable() for char in host):
        raise ValueError("Enter an IPv4 address or hostname.")
    if not 1 <= port <= 65535:
        raise ValueError("Port must be between 1 and 65535.")


def close_socket(connection):
    # Shut down the stream to wake a thread waiting in recv().
    try:
        connection.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    connection.close()
