# Python Networking Chat

## Overview

A terminal chat application for exploring TCP sockets and threading in the
BYU–Idaho CSE 310 Networking module. Users can send public and private
messages, list connected users, and leave and rejoin the chat.

**Software demonstration video URL** — Add the video link after recording.

## Instructions for Build and Use

Use Python 3.11 or newer. The project runs directly from the terminal and uses
only the Python standard library.

### Running the Application

From the project folder, start the server in one terminal. Run each client
command in a separate terminal.

```sh
python3 server.py
python3 client.py --username Sam
python3 client.py --username Alex
python3 client.py --username Jake
```

Omit `--username` to enter a username at the prompt. Both programs accept
`--host` and `--port`. The default address is `127.0.0.1:5050`. Use Ctrl+C
to stop the server. Use `python` or `py -3` if that is your Python launcher.

### Available Commands

| Input | Action |
| --- | --- |
| Plain text | Send a public message to everyone, including the sender |
| `/msg USER MESSAGE` | Send a message to one user and receive confirmation |
| `/users` | List connected users |
| `/help` | Show commands |
| `/quit` | Disconnect from the server |

### Demo and Echo Practice

Send a public message with three clients connected. Then send
`/msg Alex Hello Alex!` from Sam and check Alex's and Jake's terminals.
Run `/users`, have Jake quit, then connect a fourth username. To demonstrate
unexpected disconnects, terminate one client and check the list again.

For a smaller TCP example, run `python3 practice/echo_server.py` and
`python3 practice/echo_client.py` in separate terminals. The client sends
“Hello World” and receives the same bytes on port 5051. The echo client
signals the end of its request by closing its side of the write stream.

## Network Communication

The server binds a TCP socket to localhost, listens, and calls `accept()`
to get a separate socket for each client. Localhost routes traffic back to
the same computer. The port identifies the chat service on that computer.

Chat keeps each connection open and sends UTF-8 JSON objects followed by
newlines. TCP delivers an ordered byte stream, so one `recv()` might return
part of a message or several messages. The decoder saves incomplete bytes
until a newline arrives. The frame limit is 16,384 bytes including the newline.

```jsonl
{"type":"broadcast","message":"Hello everyone!"}
{"type":"broadcast","sender":"Sam","message":"Hello everyone!"}
```

The server uses one thread per connection. A shared lock protects the user
list, and a lock per connection prevents overlapping writes to its socket.
The client uses a receiver thread so messages can arrive while the user types.
When a client quits or its socket closes, the server releases its username and
continues accepting connections.

## Development Environment

Python, Visual Studio Code, a terminal, and Git. The main standard-library
modules are `socket`, `threading`, `json`, and `argparse`. Tests use `unittest`.

## Testing

```sh
python3 -m unittest -v
```

The tests run over local TCP using ports assigned by the operating system.

## Course Requirements

| Requirement | How chat demonstrates it |
| --- | --- |
| Listen on an IP address and port | The server calls `socket()`, `bind()`, `listen()`, and `accept()`. |
| Connect a client | The client opens a TCP socket and calls `connect()`. |
| Send a request | The client encodes a JSON request and sends it with `sendall()`. |
| Process and respond | The server reads with `recv()`, decodes the request, and sends a reply. |
| Handle disconnects | The server removes the user, closes the socket, and accepts new clients. |

The course asks for one stretch challenge. This project supports two:
five request types (join, broadcast, private, users, disconnect) and
simultaneous connections, demonstrated with three clients.

## Useful Websites to Learn More

- [CSE 310 module descriptions](https://macbeth-byui.github.io/cse310-course/module_descriptions.html)
- [Python socket library](https://docs.python.org/3/library/socket.html)
- [Python socket programming HOWTO](https://docs.python.org/3/howto/sockets.html)
- [Python threading library](https://docs.python.org/3/library/threading.html)
- [Python JSON library](https://docs.python.org/3/library/json.html)

## Future Work

- Graphical interface
- User authentication
- Encrypted connections
- Saved chat history

Chat is IPv4-only, in memory, and unencrypted. If the server stops while the
client is waiting for input, press Enter to leave the prompt.
