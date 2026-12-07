"""Echo bytes back over a single TCP connection per client."""
import socket


def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 5051))
        listener.listen()
        print("Echo server listening on 127.0.0.1:5051", flush=True)
        while True:
            connection, _ = listener.accept()
            with connection:
                while data := connection.recv(4096):
                    connection.sendall(data)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
