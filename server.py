"""Threaded TCP chat server."""
import argparse
import os
import socket
import threading
from time import monotonic

from protocol import (
    BUFFER_SIZE, DEFAULT_HOST, DEFAULT_PORT, REQUEST_TYPES, MessageDecoder,
    close_socket, encode_message, validate_endpoint, validate_request,
)


class Client:
    def __init__(self, connection):
        self.connection = connection
        self.username = ""
        self.ready = False
        self.send_lock = threading.Lock()

    def send(self, message):
        # Several workers can write to this socket. Send each frame as a unit.
        with self.send_lock:
            try:
                self.connection.sendall(encode_message(message))
                return True
            except OSError:
                close_socket(self.connection)
                return False

    def respond(self, request, message="", status="ok", **fields):
        return self.send(dict(type="response", request=request, status=status,
                              message=message, **fields))


class ChatServer:
    def __init__(self, host=DEFAULT_HOST, port=DEFAULT_PORT, *,
                 max_clients=20, handshake_timeout=10):
        if type(max_clients) is not int or max_clients < 1:
            raise ValueError("Connection capacity must be a positive integer.")
        if not 0 < handshake_timeout < float("inf"):
            raise ValueError("Join timeout must be positive and finite.")
        if type(port) is not int or not 0 <= port <= 65535:
            raise ValueError("Port must be between 0 and 65535.")
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            if os.name == "nt":
                self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
            else:
                self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.listener.bind((host, port))
            self.listener.listen()
            self.listener.settimeout(0.5)
        except (OSError, ValueError, OverflowError):
            self.listener.close()
            raise
        self.host, self.port = self.listener.getsockname()
        self.max_clients = max_clients
        self.handshake_timeout = handshake_timeout
        self.stopping = threading.Event()
        # Workers share the connected sockets and username registry.
        self.lock = threading.Lock()
        self.connections = set()
        self.users = {}

    def serve_forever(self):
        while not self.stopping.is_set():
            try:
                connection, _ = self.listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if self.stopping.is_set():
                    return
                raise

            connection.settimeout(min(1, self.handshake_timeout))
            client = Client(connection)
            with self.lock:
                admitted = not self.stopping.is_set() and len(self.connections) < self.max_clients
                if admitted:
                    self.connections.add(client)
            if admitted:
                # A separate thread lets each client receive requests independently.
                threading.Thread(target=self.handle_client, args=(client,), daemon=True).start()
            else:
                if not self.stopping.is_set():
                    client.respond("join", "Server is full.", "error")
                close_socket(connection)

    def handle_client(self, client):
        decoder = MessageDecoder()
        join_deadline = monotonic() + self.handshake_timeout
        leaving = False
        try:
            while not self.stopping.is_set():
                try:
                    data = client.connection.recv(BUFFER_SIZE)
                except TimeoutError:
                    data = None
                if not client.ready and monotonic() >= join_deadline:
                    client.respond("join", "Join timed out.", "error")
                    return
                if data is None:
                    continue
                if not data:
                    return
                for request in decoder.feed(data):
                    if client.ready and request and request["type"] == "disconnect":
                        leaving = True
                        return
                    if not self.process_request(client, request):
                        return
        except ValueError as error:
            client.respond("unknown", str(error), "error")
        except OSError:
            pass
        finally:
            with self.lock:
                if client.username:
                    del self.users[client.username.casefold()]
            if leaving:
                client.respond("disconnect", "Disconnected successfully.")
            close_socket(client.connection)
            with self.lock:
                self.connections.discard(client)
            if client.ready:
                print(f"{client.username} disconnected.", flush=True)
                self.broadcast(dict(type="system", message=f"{client.username} left the chat."))

    def join(self, client, username):
        key = username.casefold()
        with self.lock:
            available = key not in self.users and not self.stopping.is_set()
            if available:
                client.username = username
                self.users[key] = client
        if not available:
            client.respond("join", "Username is already in use.", "error")
            return False
        if not client.respond("join", f"Connected as {username}."):
            return False
        client.connection.settimeout(1)
        with self.lock:
            client.ready = True
        print(f"{username} connected.", flush=True)
        self.broadcast(dict(type="system", message=f"{username} joined the chat."))
        return True

    def process_request(self, client, request):
        kind = request["type"] if request else "unknown"
        try:
            if request is None:
                raise ValueError("Expected a valid UTF-8 JSON message.")
            validate_request(request)
        except ValueError as error:
            client.respond(kind if kind in REQUEST_TYPES else "unknown", str(error), "error")
            return client.ready

        if not client.ready:
            if kind == "join":
                return self.join(client, request["username"])
            client.respond(kind, "Join first.", "error")
            return False
        if kind == "join":
            client.respond(kind, "Already joined.", "error")
        elif kind == "broadcast":
            self.broadcast(dict(type=kind, sender=client.username, message=request["message"]))
            client.respond(kind, "Public message sent.")
        elif kind == "private":
            self.send_private_message(client, request)
        elif kind == "users":
            users = sorted((user.username for user in self.connected_users()), key=str.casefold)
            client.respond(kind, users=users)
        return True

    def connected_users(self):
        with self.lock:
            return [client for client in self.users.values() if client.ready]

    def broadcast(self, message):
        # Take a snapshot so socket writes happen outside the registry lock.
        for client in self.connected_users():
            if self.stopping.is_set():
                break
            client.send(message)

    def send_private_message(self, client, request):
        with self.lock:
            recipient = self.users.get(request["recipient"].casefold())
            if recipient and not recipient.ready:
                recipient = None
        message = request["message"]
        if recipient and recipient.send(dict(type="private", sender=client.username,
                                             recipient=recipient.username, message=message)):
            client.respond("private", "Private message sent.", recipient=recipient.username,
                           delivered_message=message)
        else:
            client.respond("private", "The requested user is not connected.", "error")

    def shutdown(self):
        self.stopping.set()
        with self.lock:
            clients = list(self.connections)
        close_socket(self.listener)
        for client in clients:
            close_socket(client.connection)


def main():
    parser = argparse.ArgumentParser(description="Run the IPv4 TCP chat server.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()
    try:
        validate_endpoint(args.host, args.port)
    except ValueError as error:
        parser.error(str(error))
    try:
        server = ChatServer(args.host, args.port)
        try:
            print(f"Chat server listening on {server.host}:{server.port}", flush=True)
            print("Waiting for clients. Press Ctrl+C to stop.", flush=True)
            server.serve_forever()
        finally:
            server.shutdown()
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError) as error:
        print(f"Server error: {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
