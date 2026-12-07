"""Send a message and read the echo through EOF."""
import socket


def main():
    message = "Hello World"
    with socket.create_connection(("127.0.0.1", 5051), timeout=5) as connection:
        print(f"Client sends: {message}")
        connection.sendall(message.encode("utf-8"))
        connection.shutdown(socket.SHUT_WR)
        with connection.makefile("rb") as stream:
            print(f"Server responds: {stream.read().decode('utf-8')}")


if __name__ == "__main__":
    main()
