"""Focused checks for the chat protocol and real localhost connections."""
import json
import socket
import threading
import unittest
from time import monotonic

from client import incoming, parse_command, run_chat
from protocol import (
    MAX_FRAME_SIZE, MessageDecoder, close_socket, encode_message, validate_request,
)
from server import ChatServer


class Peer:
    """A real socket with bounded line reads for integration assertions."""

    def __init__(self, case, server):
        self.socket = socket.create_connection((server.host, server.port), timeout=3)
        case.addCleanup(self.socket.close)
        self.stream = self.socket.makefile("rb")
        case.addCleanup(self.stream.close)

    def send(self, kind, **fields):
        self.socket.sendall(encode_message(dict(type=kind, **fields)))

    def read(self):
        line = self.stream.readline()
        return json.loads(line) if line else None

    def expect(self, kind, *, request=None, status=None, **fields):
        # The timeout is per socket read. Bound the number of skipped events too.
        for _ in range(100):
            message = self.read()
            if message is None:
                break
            if (message["type"] == kind
                    and (request is None or message.get("request") == request)
                    and all(message.get(key) == value for key, value in fields.items())):
                if status is not None and message.get("status") != status:
                    raise AssertionError(f"Unexpected response: {message}")
                return message
        raise AssertionError(f"Missing {kind} {request} {fields}")

    def join(self, name):
        self.send("join", username=name)
        return self.expect("response", request="join", status="ok")


def start_server(case, **options):
    server = ChatServer(port=0, **options)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def cleanup():
        server.shutdown()
        thread.join(3)
        case.assertFalse(thread.is_alive())

    case.addCleanup(cleanup)
    return server


class ProtocolTests(unittest.TestCase):
    def test_frame_limit_and_validation(self):
        exact = b'{"type":"users"}'.ljust(MAX_FRAME_SIZE - 1) + b"\n"
        self.assertEqual(list(MessageDecoder().feed(exact)), [{"type": "users"}])
        with self.assertRaises(ValueError):
            encode_message({"type": "users", "extra": "x" * MAX_FRAME_SIZE})
        for request in ({}, {"type": []}, {"type": "join"}, {"type": "join", "username": "a b"},
                        {"type": "broadcast", "message": "\x1b[2J"},
                        {"type": "broadcast", "message": "\ud800"}):
            with self.subTest(request=request), self.assertRaises(ValueError):
                validate_request(request)


class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.server = start_server(self)

    def connect(self, name):
        peer = Peer(self, self.server)
        peer.join(name)
        return peer

    def test_three_clients_public_private_and_user_list(self):
        sam, alex, jake = (self.connect(name) for name in ("Sam", "Alex", "Jake"))
        sam.send("broadcast", message="Hello everyone!", sender="Jake")
        for peer in (sam, alex, jake):
            peer.expect("broadcast", sender="Sam", message="Hello everyone!")
        sam.expect("response", request="broadcast", status="ok")
        sam.send("private", recipient="aLeX", message="Hello Alex!")
        alex.expect("private", sender="Sam", recipient="Alex", message="Hello Alex!")
        confirmation = sam.expect("response", request="private", status="ok")
        self.assertEqual(confirmation["delivered_message"], "Hello Alex!")
        for peer in (sam, jake):
            peer.send("users")
            # Any wrongly routed private event precedes this response.
            while (message := peer.read())["type"] == "system":
                pass
            self.assertEqual(message["type"], "response")
            self.assertEqual(message["request"], "users")
            self.assertEqual(message["users"], ["Alex", "Jake", "Sam"])

    def test_request_errors_and_recovery(self):
        early = Peer(self, self.server)
        early.send("users")
        early.expect("response", request="users", status="error")
        self.assertIsNone(early.read())
        sam = self.connect("Sam")
        duplicate = Peer(self, self.server)
        duplicate.send("join", username="sAM")
        duplicate.expect("response", request="join", status="error")
        self.assertIsNone(duplicate.read())
        sam.send("join", username="Other")
        sam.expect("response", request="join", status="error")
        sam.send("private", recipient="Nobody", message="Hello!")
        sam.expect("response", request="private", status="error")
        sam.send("broadcast", message=123)
        sam.expect("response", request="broadcast", status="error")
        sam.socket.sendall(b'\xff\n{\n{"type":"system"}\n{"type":"users"}\n')
        for _ in range(3):
            sam.expect("response", request="unknown", status="error")
        sam.expect("response", request="users", status="ok", users=["Sam"])

    def test_oversized_frame_closes_connection(self):
        sam = self.connect("Sam")
        sam.expect("system", message="Sam joined the chat.")
        sam.socket.sendall(b"x" * MAX_FRAME_SIZE)
        sam.expect("response", request="unknown", status="error")
        self.assertIsNone(sam.read())

    def test_disconnect_rejoin_and_new_users(self):
        sam = self.connect("Sam")
        jake = self.connect("Jake")
        jake.send("disconnect")
        jake.expect("response", request="disconnect", status="ok")
        self.assertIsNone(jake.read())
        sam.expect("system", message="Jake left the chat.")
        sam.send("users")
        sam.expect("response", request="users", status="ok", users=["Sam"])
        taylor = self.connect("Taylor")
        close_socket(taylor.socket)
        sam.expect("system", message="Taylor left the chat.")
        jake = self.connect("jake")
        jake.send("users")
        jake.expect("response", request="users", status="ok", users=["jake", "Sam"])
        sam.send("broadcast", message="Still here")
        jake.expect("broadcast", sender="Sam", message="Still here")

    def test_fragmented_and_combined_requests(self):
        sam = self.connect("Sam")
        request = encode_message({"type": "broadcast", "message": "café"})
        split = request.index("é".encode()) + 1
        decoder = MessageDecoder()
        self.assertEqual(list(decoder.feed(request[:split])), [])
        remainder = request[split:] + encode_message({"type": "users"})
        self.assertEqual(list(decoder.feed(remainder)), [
            {"type": "broadcast", "message": "café"}, {"type": "users"}
        ])
        sam.socket.sendall(request[:split])
        sam.socket.sendall(remainder)
        sam.expect("broadcast", message="café")
        sam.expect("response", request="users", status="ok", users=["Sam"])

    def test_concurrent_broadcasts_preserve_frames(self):
        names = ("Sam", "Alex", "Jake")
        peers = [self.connect(name) for name in names]
        expected = {(name, str(index)) for name in names for index in range(12)}

        def broadcast(peer):
            for index in range(12):
                peer.send("broadcast", message=str(index))

        threads = [threading.Thread(target=broadcast, args=(peer,)) for peer in peers]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(3)
            self.assertFalse(thread.is_alive())
        for peer in peers:
            received = set()
            for _ in range(len(expected)):
                event = peer.expect("broadcast")
                received.add((event["sender"], event["message"]))
            self.assertEqual(received, expected)

    def test_client_commands_and_join_stream(self):
        for text, kind in (("hello", "broadcast"), ("/msg Sam hi", "private"),
                           ("/users", "users"), ("/help", "help"), ("/quit", "disconnect")):
            self.assertEqual(parse_command(text)["type"], kind)
        for text in ("", "/bad", "/msg Sam", "/msg bad! hi", "x" * 1001):
            with self.assertRaises(ValueError):
                parse_command(text)
        with socket.create_connection((self.server.host, self.server.port), timeout=2) as conn:
            conn.sendall(encode_message(dict(type="join", username="Sam")))
            messages = incoming(conn, monotonic() + 2)
            self.assertEqual(next(messages)["status"], "ok")
            self.assertEqual(next(messages)["message"], "Sam joined the chat.")
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            with self.assertRaises(OSError):
                run_chat("127.0.0.1", reserved.getsockname()[1], "Sam")

    def test_capacity_join_timeout_and_shutdown(self):
        server = start_server(self, max_clients=2, handshake_timeout=0.3)
        sam = Peer(self, server)
        sam.join("Sam")
        sam.expect("system", message="Sam joined the chat.")
        pending = Peer(self, server)
        extra = Peer(self, server)
        extra.expect("response", request="join", status="error", message="Server is full.")
        self.assertIsNone(extra.read())
        pending.expect("response", request="join", status="error", message="Join timed out.")
        self.assertIsNone(pending.read())
        pending = Peer(self, server)
        server.shutdown()
        for peer in (sam, pending):
            try:
                self.assertIsNone(peer.read())
            except ConnectionResetError:
                pass
