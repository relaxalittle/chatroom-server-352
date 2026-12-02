# Chatroom Server (`threaded_server`)

A multithreaded TCP chatroom server written in Rust for CMPT 352. It listens on port `3500`, spawns a dedicated thread per client connection, and enforces the CRLF-terminated UTF-8 chatroom protocol.

## Features

- **Multithreaded TCP server** listening on `0.0.0.0:3500` with shared thread-safe room membership (`Arc<Mutex<Chatroom>>`).
- **Strict framing & validation**:
  - UTF-8 text with Unicode scalar character counting for username (`1–16` ASCII alphanumeric chars, case-sensitive) and message (`0–1000` chars) limits.
  - Strict `\r\n` (CRLF) line termination (bare `\n` or `\r` does not end a line).
  - `8192`-byte maximum line length (closes connection and announces `LEFT` if exceeded).
- **Server terminal logging**:
  - Logs client `IP:port` on connect, incoming commands, and updated member lists on join, exit, and unexpected disconnect.

## Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) (supporting `edition = "2024"`, Rust 1.85+)

## Build, Run, and Test

```bash
# Run the server on 0.0.0.0:3500
cargo run

# Run the unit and TCP integration test suite
cargo test
```

## Testing with Netcat (`ncat`)

Protocol lines must end with `\r\n`. With Nmap's `ncat`, pass `-C` (`--crlf`):

```bash
ncat -C localhost 3500
```

Example session:

```text
JOIN alice
PUBLIC hello everyone
PRIVATE bob hey there
EXIT
```

## Protocol Summary

### Client Commands & Server Pushes

| Command / Push | Direction | Description |
| :--- | :--- | :--- |
| `JOIN <username>\r\n` | Client -> Server | Join the room with a unique alphanumeric username (`1–16` chars). |
| `PUBLIC <message>\r\n` | Client -> Server | Broadcast a message (`0–1000` chars) to everyone in the room. |
| `PRIVATE <to> <message>\r\n` | Client -> Server | Send a private message (`0–1000` chars) to `<to>`. |
| `EXIT\r\n` | Client -> Server | Leave the room (if joined) and close the connection. |
| `JOINED <username>\r\n` | Server -> Clients | Broadcast when a user joins. |
| `LEFT <username>\r\n` | Server -> Clients | Broadcast to remaining users when a user exits or disconnects. |
| `PUBLIC <from> <message>\r\n` | Server -> Clients | Delivered broadcast message. |
| `PRIVATE <from> <message>\r\n` | Server -> Client | Delivered private message. |

### Status Codes

| Code | Meaning |
| :--- | :--- |
| `100` | Joined the chatroom |
| `101` | Username is already in use |
| `102` | Username is longer than 16 characters |
| `103` | Username contains characters outside `a-z`, `A-Z`, `0-9` |
| `104` | Username is missing or empty |
| `200` | Client exited; server is closing the connection |
| `300` | Public message accepted for delivery |
| `301` | Public message is longer than 1000 characters |
| `400` | Private message accepted for delivery |
| `401` | Recipient username is not in the room |
| `402` | Private message is longer than 1000 characters |
| `403` | Recipient username is missing, empty, >16 chars, or has illegal characters |
| `500` | Malformed line, invalid UTF-8, disallowed in current state, or CR/LF in message |
