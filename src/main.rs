use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

const MAX_LINE_BYTES: usize = 8192;

/// Thread-safe chatroom state maintaining active membership and client writers.
#[derive(Default)]
struct Chatroom {
    members: HashMap<String, Arc<Mutex<TcpStream>>>,
}

impl Chatroom {
    fn new() -> Self {
        Self {
            members: HashMap::new(),
        }
    }

    fn has_member(&self, username: &str) -> bool {
        self.members.contains_key(username)
    }

    fn add_member(&mut self, username: String, writer: Arc<Mutex<TcpStream>>) -> bool {
        if self.members.contains_key(&username) {
            false
        } else {
            self.members.insert(username, writer);
            true
        }
    }

    fn remove_member(&mut self, username: &str) -> bool {
        self.members.remove(username).is_some()
    }

    fn list_members(&self) -> Vec<String> {
        let mut list: Vec<String> = self.members.keys().cloned().collect();
        list.sort();
        list
    }

    /// Returns a cloned snapshot of all active writers for broadcasting outside the lock.
    fn get_all_writers(&self) -> Vec<Arc<Mutex<TcpStream>>> {
        self.members.values().cloned().collect()
    }

    /// Retrieves a cloned writer handle for a specific user if they are in the room.
    fn get_writer(&self, username: &str) -> Option<Arc<Mutex<TcpStream>>> {
        self.members.get(username).cloned()
    }
}

/// Sends a CRLF-terminated line to a client socket.
fn send_line(writer: &Arc<Mutex<TcpStream>>, line: &str) -> io::Result<()> {
    let mut stream = match writer.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let mut payload = Vec::with_capacity(line.len() + 2);
    payload.extend_from_slice(line.as_bytes());
    payload.extend_from_slice(b"\r\n");
    stream.write_all(&payload)?;
    stream.flush()?;
    Ok(())
}

/// Sends a CRLF-terminated line and shuts down the socket while holding the writer lock.
fn send_line_and_shutdown(writer: &Arc<Mutex<TcpStream>>, line: &str) {
    let mut stream = match writer.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let mut payload = Vec::with_capacity(line.len() + 2);
    payload.extend_from_slice(line.as_bytes());
    payload.extend_from_slice(b"\r\n");
    let _ = stream.write_all(&payload);
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

/// Broadcasts a message line to client writers, ignoring failed sockets per protocol spec.
fn broadcast_to_writers(writers: &[Arc<Mutex<TcpStream>>], line: &str) {
    for writer in writers {
        let _ = send_line(writer, line);
    }
}

/// Validates a username according to Section I priority order.
fn validate_join_username(username: &str, room: &Chatroom) -> u16 {
    // 1. Missing or empty -> 104
    if username.is_empty() {
        return 104;
    }

    let char_count = username.chars().count();

    // 2. Longer than 16 characters -> 102 (takes priority over character validity)
    if char_count > 16 {
        return 102;
    }

    // 3. Contains a character outside a-z, A-Z, 0-9 -> 103
    for c in username.chars() {
        if !c.is_ascii_alphanumeric() {
            return 103;
        }
    }

    // 4. Already in use -> 101
    if room.has_member(username) {
        return 101;
    }

    // 5. Join succeeds -> 100
    100
}

/// Parses the recipient and message from the remainder of a PRIVATE command.
fn parse_private_args(remainder: &str) -> (&str, &str) {
    if remainder.is_empty() {
        return ("", "");
    }
    if let Some(space_idx) = remainder.find(' ') {
        let recipient = &remainder[..space_idx];
        let message = &remainder[space_idx + 1..];
        (recipient, message)
    } else {
        (remainder, "")
    }
}

enum ReadLineOutcome {
    Line(String),
    InvalidUtf8,
    Eof,
}

enum ReadLineError {
    ExceededLimit,
    Io(io::Error),
}

/// Reads a single line terminated strictly by `\r\n` (CRLF) up to 8192 bytes.
fn read_line_crlf<R: BufRead>(reader: &mut R) -> Result<ReadLineOutcome, ReadLineError> {
    let mut buf = Vec::new();

    loop {
        let (found_crlf, consumed_len) = {
            let available = reader.fill_buf().map_err(ReadLineError::Io)?;
            if available.is_empty() {
                if buf.is_empty() {
                    return Ok(ReadLineOutcome::Eof);
                } else {
                    return Err(ReadLineError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Connection closed before CRLF was reached",
                    )));
                }
            }

            let mut match_idx = None;
            for (i, &byte) in available.iter().enumerate() {
                if buf.len() + i + 1 > MAX_LINE_BYTES {
                    return Err(ReadLineError::ExceededLimit);
                }

                if byte == b'\n' {
                    let has_cr = if i > 0 {
                        available[i - 1] == b'\r'
                    } else {
                        buf.ends_with(b"\r")
                    };

                    if has_cr {
                        match_idx = Some(i + 1);
                        break;
                    }
                }
            }

            if let Some(len) = match_idx {
                (true, len)
            } else {
                (false, available.len())
            }
        };

        let available = reader.fill_buf().map_err(ReadLineError::Io)?;
        buf.extend_from_slice(&available[..consumed_len]);
        reader.consume(consumed_len);

        if found_crlf {
            break;
        }

        if buf.len() >= MAX_LINE_BYTES {
            return Err(ReadLineError::ExceededLimit);
        }
    }

    // Strip trailing \r\n
    if buf.ends_with(b"\r\n") {
        buf.truncate(buf.len() - 2);
    }

    match String::from_utf8(buf) {
        Ok(s) => Ok(ReadLineOutcome::Line(s)),
        Err(_) => Ok(ReadLineOutcome::InvalidUtf8),
    }
}

/// Handles an individual client connection in its own thread.
fn handle_client(stream: TcpStream, chatroom: Arc<Mutex<Chatroom>>) {
    let peer_addr = match stream.peer_addr() {
        Ok(addr) => addr.to_string(),
        Err(_) => "unknown".to_string(),
    };

    println!("[+] Client connected from: {}", peer_addr);

    let writer_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[!] [{}] Failed to clone stream for writing: {}", peer_addr, e);
            return;
        }
    };
    let client_writer = Arc::new(Mutex::new(writer_stream));

    let mut current_user: Option<String> = None;
    let mut reader = BufReader::new(stream);

    loop {
        match read_line_crlf(&mut reader) {
            Ok(ReadLineOutcome::InvalidUtf8) => {
                println!("[!] [{}] Line was not valid UTF-8, replying 500", peer_addr);
                let _ = send_line(&client_writer, "500");
                continue;
            }
            Ok(ReadLineOutcome::Line(raw_line)) => {
                let line = raw_line.as_str();
                println!("[{}]: {}", peer_addr, line);

                if line.starts_with("JOIN ") || line == "JOIN" {
                    // Protocol: A connection already in the room that sends a second JOIN receives 500
                    if current_user.is_some() {
                        println!(
                            "[!] [{}] Already in room ('{}'), rejecting second JOIN with 500",
                            peer_addr,
                            current_user.as_ref().unwrap()
                        );
                        let _ = send_line(&client_writer, "500");
                        continue;
                    }

                    let username = if line.starts_with("JOIN ") {
                        &line[5..]
                    } else {
                        ""
                    };

                    let status = {
                        let mut room = chatroom.lock().unwrap();
                        let status = validate_join_username(username, &room);

                        if status == 100 {
                            room.add_member(username.to_string(), Arc::clone(&client_writer));
                            current_user = Some(username.to_string());
                            let members = room.list_members();
                            println!(
                                "[+] [{}] '{}' successfully joined the chatroom (status 100).",
                                peer_addr, username
                            );
                            println!("[=] Current Members ({}): {:?}", members.len(), members);
                            // Broadcast JOINED <username> to every user in the room while holding
                            // the room lock so no departure/message overtakes JOINED.
                            let push_msg = format!("JOINED {}", username);
                            let writers_to_notify = room.get_all_writers();
                            broadcast_to_writers(&writers_to_notify, &push_msg);
                        }
                        status
                    };

                    if status == 100 {
                        // Send 100 status code reply to joining client
                        let _ = send_line(&client_writer, "100");
                    } else {
                        println!(
                            "[!] [{}] JOIN '{}' rejected with status {}",
                            peer_addr, username, status
                        );
                        let _ = send_line(&client_writer, &status.to_string());
                    }
                } else if line.starts_with("PUBLIC ") || line == "PUBLIC" {
                    // Protocol Section III: Broadcast Messages
                    let sender_name = match current_user {
                        Some(ref name) => name.clone(),
                        None => {
                            println!("[!] [{}] PUBLIC before JOIN, replying 500", peer_addr);
                            let _ = send_line(&client_writer, "500");
                            continue;
                        }
                    };

                    let message = if line.starts_with("PUBLIC ") {
                        &line[7..]
                    } else {
                        ""
                    };

                    // Priority order for PUBLIC:
                    // 1. Carriage return or line feed -> 500
                    if message.contains('\r') || message.contains('\n') {
                        println!("[!] [{}] PUBLIC message contains CR or LF, replying 500", peer_addr);
                        let _ = send_line(&client_writer, "500");
                        continue;
                    }

                    // 2. Longer than 1000 characters -> 301
                    if message.chars().count() > 1000 {
                        println!("[!] [{}] PUBLIC message > 1000 chars, replying 301", peer_addr);
                        let _ = send_line(&client_writer, "301");
                        continue;
                    }

                    // 3. Accepted -> 300
                    let writers = {
                        let room = chatroom.lock().unwrap();
                        room.get_all_writers()
                    };

                    // Broadcast: PUBLIC <from username> <message>
                    let push_msg = format!("PUBLIC {} {}", sender_name, message);
                    broadcast_to_writers(&writers, &push_msg);

                    // Send 300 status reply to sender
                    let _ = send_line(&client_writer, "300");
                    println!("[*] [{}] ({}) broadcast public message (status 300)", peer_addr, sender_name);
                } else if line.starts_with("PRIVATE ") || line == "PRIVATE" {
                    // Protocol Section IV: Private Messages
                    let sender_name = match current_user {
                        Some(ref name) => name.clone(),
                        None => {
                            println!("[!] [{}] PRIVATE before JOIN, replying 500", peer_addr);
                            let _ = send_line(&client_writer, "500");
                            continue;
                        }
                    };

                    let remainder = if line.starts_with("PRIVATE ") {
                        &line[8..]
                    } else {
                        ""
                    };

                    let (recipient, message) = parse_private_args(remainder);

                    // Priority order for PRIVATE:
                    // 1. Recipient username check (empty, >16 chars, or non-alphanumeric) -> 403
                    if recipient.is_empty()
                        || recipient.chars().count() > 16
                        || !recipient.chars().all(|c| c.is_ascii_alphanumeric())
                    {
                        println!("[!] [{}] PRIVATE recipient '{}' invalid, replying 403", peer_addr, recipient);
                        let _ = send_line(&client_writer, "403");
                        continue;
                    }

                    // 2. Message contains carriage return or line feed -> 500
                    if message.contains('\r') || message.contains('\n') {
                        println!("[!] [{}] PRIVATE message contains CR or LF, replying 500", peer_addr);
                        let _ = send_line(&client_writer, "500");
                        continue;
                    }

                    // 3. Message longer than 1000 characters -> 402
                    if message.chars().count() > 1000 {
                        println!("[!] [{}] PRIVATE message > 1000 chars, replying 402", peer_addr);
                        let _ = send_line(&client_writer, "402");
                        continue;
                    }

                    // 4. Recipient in room check -> 401 if not found, 400 if accepted
                    let target_writer = {
                        let room = chatroom.lock().unwrap();
                        room.get_writer(recipient)
                    };

                    match target_writer {
                        None => {
                            println!("[!] [{}] PRIVATE recipient '{}' not in room, replying 401", peer_addr, recipient);
                            let _ = send_line(&client_writer, "401");
                        }
                        Some(writer) => {
                            // Push line: PRIVATE <from username> <message>
                            let push_msg = format!("PRIVATE {} {}", sender_name, message);
                            let _ = send_line(&writer, &push_msg);

                            // Reply 400 status to sender
                            let _ = send_line(&client_writer, "400");
                            println!("[*] [{}] ({}) -> ({}) private message delivered (status 400)", peer_addr, sender_name, recipient);
                        }
                    }
                } else if line == "EXIT" {
                    // Protocol: Exact match "EXIT".
                    if let Some(ref name) = current_user {
                        remove_member_and_announce_left(
                            &chatroom,
                            name,
                            &peer_addr,
                            "exited the chatroom",
                        );
                    } else {
                        println!("[-] [{}] Client exited (was not in room).", peer_addr);
                    }

                    // Send 200 status code to exiting client and close the TCP connection
                    send_line_and_shutdown(&client_writer, "200");
                    current_user = None;
                    break; // Close TCP connection
                } else if line.starts_with("EXIT ") {
                    println!("[!] [{}] Malformed EXIT line, replying 500", peer_addr);
                    let _ = send_line(&client_writer, "500");
                } else if line.starts_with("JOINED ")
                    || line == "JOINED"
                    || line.starts_with("LEFT ")
                    || line == "LEFT"
                {
                    println!("[!] [{}] Forbidden client command ('{}'), replying 500", peer_addr, line);
                    let _ = send_line(&client_writer, "500");
                } else {
                    println!("[!] [{}] Unrecognized or invalid command, replying 500", peer_addr);
                    let _ = send_line(&client_writer, "500");
                }
            }
            Ok(ReadLineOutcome::Eof) => {
                println!("[-] Client disconnected (EOF): {}", peer_addr);
                break;
            }
            Err(ReadLineError::ExceededLimit) => {
                eprintln!(
                    "[!] [{}] Line exceeded 8192 bytes limit. Closing connection.",
                    peer_addr
                );
                break;
            }
            Err(ReadLineError::Io(e)) => {
                eprintln!("[!] Connection error with {}: {}", peer_addr, e);
                break;
            }
        }
    }

    // Cleanup: If client disconnected unexpectedly without sending EXIT (or line limit exceeded)
    if let Some(ref name) = current_user {
        remove_member_and_announce_left(
            &chatroom,
            name,
            &peer_addr,
            "disconnected unexpectedly",
        );
    }

    if let Ok(stream) = client_writer.lock() {
        let _ = stream.shutdown(Shutdown::Both);
    }
}

/// Removes a member and sends `LEFT <username>` to remaining users before releasing the room lock,
/// ensuring the username only becomes available for a new `JOIN` after `LEFT` has been sent.
fn remove_member_and_announce_left(
    chatroom: &Arc<Mutex<Chatroom>>,
    username: &str,
    peer_addr: &str,
    reason: &str,
) {
    let mut room = chatroom.lock().unwrap();
    if room.remove_member(username) {
        let members = room.list_members();
        println!("[-] [{}] '{}' {}.", peer_addr, username, reason);
        println!("[=] Current Members ({}): {:?}", members.len(), members);
        let remaining_writers = room.get_all_writers();
        let left_msg = format!("LEFT {}", username);
        broadcast_to_writers(&remaining_writers, &left_msg);
    }
}

/// Accepts incoming TCP connections on `listener` and spawns a thread for each client.
fn serve_listener(listener: TcpListener) -> io::Result<()> {
    let chatroom = Arc::new(Mutex::new(Chatroom::new()));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let chatroom_clone = Arc::clone(&chatroom);
                thread::spawn(move || {
                    handle_client(stream, chatroom_clone);
                });
            }
            Err(e) => {
                eprintln!("Failed to accept incoming connection: {}", e);
            }
        }
    }

    Ok(())
}

fn main() -> io::Result<()> {
    let bind_addr = "0.0.0.0:3500";
    let listener = TcpListener::bind(bind_addr)?;
    println!("Chatroom server listening on {}", bind_addr);
    serve_listener(listener)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::SocketAddr;
    use std::time::Duration;

    struct TestClient {
        stream: TcpStream,
        reader: BufReader<TcpStream>,
    }

    impl TestClient {
        fn connect(addr: SocketAddr) -> Self {
            let stream = TcpStream::connect(addr).expect("connect to test server");
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .expect("set read timeout");
            let reader_stream = stream.try_clone().expect("clone stream");
            Self {
                stream,
                reader: BufReader::new(reader_stream),
            }
        }

        fn send_raw(&mut self, bytes: &[u8]) {
            self.stream.write_all(bytes).expect("write raw bytes");
            self.stream.flush().expect("flush");
        }

        fn send_line(&mut self, line: &str) {
            self.send_raw(format!("{}\r\n", line).as_bytes());
        }

        fn read_line(&mut self) -> Option<String> {
            let mut buf = Vec::new();
            loop {
                let mut byte = [0u8; 1];
                match self.reader.read(&mut byte) {
                    Ok(0) => {
                        if buf.is_empty() {
                            return None;
                        }
                        panic!("EOF before CRLF: {:?}", String::from_utf8_lossy(&buf));
                    }
                    Ok(_) => {
                        buf.push(byte[0]);
                        if buf.ends_with(b"\r\n") {
                            buf.truncate(buf.len() - 2);
                            return Some(String::from_utf8(buf).expect("valid utf8 from server"));
                        }
                    }
                    Err(e) => panic!("read_line failed: {}", e),
                }
            }
        }

        fn expect_line(&mut self, expected: &str) {
            let actual = self.read_line().unwrap_or_else(|| {
                panic!("expected {:?}, got EOF", expected);
            });
            assert_eq!(actual, expected);
        }

        fn expect_eof(&mut self) {
            let mut byte = [0u8; 1];
            let n = self.reader.read(&mut byte).expect("read for EOF");
            assert_eq!(n, 0, "expected EOF, got byte {:?}", byte[0]);
        }

        /// Reads lines until status code (`100`) and `JOINED <name>` have both arrived
        /// (protocol allows either order on the joining client).
        fn join(&mut self, username: &str) {
            self.send_line(&format!("JOIN {}", username));
            let first = self.read_line().expect("first join line");
            let second = self.read_line().expect("second join line");
            let joined = format!("JOINED {}", username);
            assert!(
                (first == "100" && second == joined) || (first == joined && second == "100"),
                "unexpected join responses: {:?}, {:?}",
                first,
                second
            );
        }
    }

    fn start_test_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = listener.local_addr().expect("local addr");
        thread::spawn(move || {
            let _ = serve_listener(listener);
        });
        addr
    }

    #[test]
    fn unit_parse_private_args() {
        assert_eq!(parse_private_args(""), ("", ""));
        assert_eq!(parse_private_args("bob"), ("bob", ""));
        assert_eq!(parse_private_args("bob "), ("bob", ""));
        assert_eq!(parse_private_args("bob hi there"), ("bob", "hi there"));
        assert_eq!(parse_private_args(" bob hi"), ("", "bob hi"));
    }

    #[test]
    fn unit_read_line_crlf_edge_cases() {
        // Split \r and \n across chunks, plus bare \n and bare \r inside line.
        struct ChunkedReader<'a> {
            chunks: Vec<&'a [u8]>,
            idx: usize,
        }
        impl<'a> BufRead for ChunkedReader<'a> {
            fn fill_buf(&mut self) -> io::Result<&[u8]> {
                if self.idx < self.chunks.len() {
                    Ok(self.chunks[self.idx])
                } else {
                    Ok(&[])
                }
            }
            fn consume(&mut self, amt: usize) {
                self.chunks[self.idx] = &self.chunks[self.idx][amt..];
                if self.chunks[self.idx].is_empty() {
                    self.idx += 1;
                }
            }
        }
        impl<'a> Read for ChunkedReader<'a> {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                let avail = self.fill_buf()?;
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                self.consume(n);
                Ok(n)
            }
        }

        let mut reader = ChunkedReader {
            chunks: vec![b"PUBLIC a\nb\rc\r", b"\n"],
            idx: 0,
        };
        match read_line_crlf(&mut reader) {
            Ok(ReadLineOutcome::Line(s)) => assert_eq!(s, "PUBLIC a\nb\rc"),
            _ => panic!("expected Line"),
        }

        // Exact 8192 bytes WITH \r\n succeeds.
        let mut exact_ok = vec![b'a'; 8190];
        exact_ok.extend_from_slice(b"\r\n");
        let mut cursor_ok = io::Cursor::new(exact_ok);
        match read_line_crlf(&mut cursor_ok) {
            Ok(ReadLineOutcome::Line(s)) => assert_eq!(s.len(), 8190),
            _ => panic!("expected 8192-byte CRLF line to succeed"),
        }

        // Exact 8192 bytes WITHOUT \r\n returns ExceededLimit immediately.
        let exact_no_crlf = vec![b'a'; 8192];
        let mut cursor_limit = io::Cursor::new(exact_no_crlf);
        assert!(matches!(
            read_line_crlf(&mut cursor_limit),
            Err(ReadLineError::ExceededLimit)
        ));

        // 8193 bytes WITH \r\n returns ExceededLimit.
        let mut too_long = vec![b'a'; 8191];
        too_long.extend_from_slice(b"\r\n");
        let mut cursor_too_long = io::Cursor::new(too_long);
        assert!(matches!(
            read_line_crlf(&mut cursor_too_long),
            Err(ReadLineError::ExceededLimit)
        ));

        // Invalid UTF-8 returns InvalidUtf8.
        let mut invalid_utf8 = io::Cursor::new(b"JOIN \xff\xfe\r\n".to_vec());
        assert!(matches!(
            read_line_crlf(&mut invalid_utf8),
            Ok(ReadLineOutcome::InvalidUtf8)
        ));
    }

    #[test]
    fn test_join_validation_and_case_sensitivity() {
        let addr = start_test_server();
        let mut c1 = TestClient::connect(addr);

        c1.send_line("JOIN");
        c1.expect_line("104");

        c1.send_line("JOIN ");
        c1.expect_line("104");

        c1.send_line("JOIN 12345678901234567");
        c1.expect_line("102");

        // >16 chars AND illegal char must still return 102, not 103.
        c1.send_line("JOIN 1234567890123456!");
        c1.expect_line("102");

        c1.send_line("JOIN bad_name");
        c1.expect_line("103");

        c1.send_line("JOIN  Ada");
        c1.expect_line("103");

        // Case-sensitive join succeeds.
        c1.join("Ada");

        // Second JOIN on same connection gets 500 and keeps username.
        c1.send_line("JOIN other");
        c1.expect_line("500");

        let mut c2 = TestClient::connect(addr);
        c2.send_line("JOIN Ada");
        c2.expect_line("101");

        c2.join("ada");
        c1.expect_line("JOINED ada");

        c1.send_line("EXIT");
        c1.expect_line("200");
        c1.expect_eof();
        c2.expect_line("LEFT Ada");

        c2.send_line("EXIT");
        c2.expect_line("200");
        c2.expect_eof();
    }

    #[test]
    fn test_exit_malformed_prejoin_and_unexpected_disconnect() {
        let addr = start_test_server();

        // EXIT before JOIN -> 200, closes connection, no LEFT.
        let mut pre = TestClient::connect(addr);
        pre.send_line("EXIT");
        pre.expect_line("200");
        pre.expect_eof();

        let mut alice = TestClient::connect(addr);
        alice.join("alice");

        let mut bob = TestClient::connect(addr);
        bob.join("bob");
        alice.expect_line("JOINED bob");

        // Malformed EXIT -> 500, stays in room.
        bob.send_line("EXIT ");
        bob.expect_line("500");
        bob.send_line("EXIT extra");
        bob.expect_line("500");
        bob.send_line("exit");
        bob.expect_line("500");
        bob.send_line("\u{feff}EXIT");
        bob.expect_line("500");

        // Unexpected TCP drop announces LEFT bob.
        drop(bob);
        alice.expect_line("LEFT bob");

        // Username bob is now reusable.
        let mut bob2 = TestClient::connect(addr);
        bob2.join("bob");
        alice.expect_line("JOINED bob");

        alice.send_line("EXIT");
        alice.expect_line("200");
        bob2.expect_line("LEFT alice");
        bob2.send_line("EXIT");
        bob2.expect_line("200");
    }

    #[test]
    fn test_public_messages_and_unicode_limits() {
        let addr = start_test_server();
        let mut alice = TestClient::connect(addr);

        // Pre-join PUBLIC -> 500.
        alice.send_line("PUBLIC hi");
        alice.expect_line("500");

        alice.join("alice");

        let mut bob = TestClient::connect(addr);
        bob.join("bob");
        alice.expect_line("JOINED bob");

        // Empty PUBLIC and PUBLIC with trailing space.
        alice.send_line("PUBLIC");
        alice.expect_line("PUBLIC alice ");
        alice.expect_line("300");
        bob.expect_line("PUBLIC alice ");

        alice.send_line("PUBLIC ");
        alice.expect_line("PUBLIC alice ");
        alice.expect_line("300");
        bob.expect_line("PUBLIC alice ");

        // Internal spaces preserved.
        alice.send_line("PUBLIC  hello   world ");
        alice.expect_line("PUBLIC alice  hello   world ");
        alice.expect_line("300");
        bob.expect_line("PUBLIC alice  hello   world ");

        // Bare LF and bare CR inside message -> 500, not delivered.
        alice.send_raw(b"PUBLIC line1\nline2\r\n");
        alice.expect_line("500");
        alice.send_raw(b"PUBLIC line1\rline2\r\n");
        alice.expect_line("500");

        // 1000 4-byte Unicode characters -> 300 (character count, not bytes).
        let ok_1000: String = std::iter::repeat('🦀').take(1000).collect();
        alice.send_line(&format!("PUBLIC {}", ok_1000));
        alice.expect_line(&format!("PUBLIC alice {}", ok_1000));
        alice.expect_line("300");
        bob.expect_line(&format!("PUBLIC alice {}", ok_1000));

        // 1001 characters -> 301, not delivered.
        let bad_1001: String = std::iter::repeat('🦀').take(1001).collect();
        alice.send_line(&format!("PUBLIC {}", bad_1001));
        alice.expect_line("301");

        // Confirm nothing extra was pushed to bob.
        bob.send_line("EXIT");
        bob.expect_line("200");
        alice.expect_line("LEFT bob");
        alice.send_line("EXIT");
        alice.expect_line("200");
    }

    #[test]
    fn test_private_messages_and_priority_order() {
        let addr = start_test_server();
        let mut alice = TestClient::connect(addr);

        // Pre-join PRIVATE -> 500.
        alice.send_line("PRIVATE bob hi");
        alice.expect_line("500");

        alice.join("alice");
        let mut bob = TestClient::connect(addr);
        bob.join("bob");
        alice.expect_line("JOINED bob");
        let mut charlie = TestClient::connect(addr);
        charlie.join("charlie");
        alice.expect_line("JOINED charlie");
        bob.expect_line("JOINED charlie");

        // 403 checks (missing, empty, >16 chars, illegal char), even with CR/LF in message.
        alice.send_line("PRIVATE");
        alice.expect_line("403");
        alice.send_line("PRIVATE ");
        alice.expect_line("403");
        alice.send_line("PRIVATE  bob hi");
        alice.expect_line("403");
        alice.send_line("PRIVATE 12345678901234567 hi");
        alice.expect_line("403");
        alice.send_raw(b"PRIVATE bad!user hi\nmore\r\n");
        alice.expect_line("403");

        // 500 (CR/LF in message) has priority over 402 (>1000 chars) and 401 (unknown recipient).
        let long_with_lf = format!("{}a\n", "x".repeat(1001));
        alice.send_line(&format!("PRIVATE nobody {}", long_with_lf));
        alice.expect_line("500");

        // 402 (>1000 chars) has priority over 401 (unknown recipient).
        let long_msg = "x".repeat(1001);
        alice.send_line(&format!("PRIVATE nobody {}", long_msg));
        alice.expect_line("402");

        // 401 when recipient not in room.
        alice.send_line("PRIVATE nobody hello");
        alice.expect_line("401");

        // Valid empty and non-empty private messages.
        alice.send_line("PRIVATE bob");
        alice.expect_line("400");
        bob.expect_line("PRIVATE alice ");

        alice.send_line("PRIVATE bob secret  msg");
        alice.expect_line("400");
        bob.expect_line("PRIVATE alice secret  msg");

        // Self-addressed private message -> 400.
        alice.send_line("PRIVATE alice note to self");
        alice.expect_line("PRIVATE alice note to self");
        alice.expect_line("400");

        // Charlie should not have received any of the private messages.
        charlie.send_line("EXIT");
        charlie.expect_line("200");
        alice.expect_line("LEFT charlie");
        bob.expect_line("LEFT charlie");

        alice.send_line("EXIT");
        alice.expect_line("200");
        bob.expect_line("LEFT alice");
        bob.send_line("EXIT");
        bob.expect_line("200");
    }

    #[test]
    fn test_pipelining_fragmentation_invalid_utf8_and_line_limit() {
        let addr = start_test_server();
        let mut alice = TestClient::connect(addr);
        alice.join("alice");

        let mut bob = TestClient::connect(addr);

        // Fragmented JOIN across multiple TCP writes.
        bob.send_raw(b"JOIN ");
        thread::sleep(Duration::from_millis(20));
        bob.send_raw(b"bo");
        thread::sleep(Duration::from_millis(20));
        bob.send_raw(b"b\r");
        thread::sleep(Duration::from_millis(20));
        bob.send_raw(b"\n");
        let l1 = bob.read_line().unwrap();
        let l2 = bob.read_line().unwrap();
        assert!((l1 == "100" && l2 == "JOINED bob") || (l1 == "JOINED bob" && l2 == "100"));
        alice.expect_line("JOINED bob");

        // Invalid UTF-8 line returns 500 and keeps state/connection open.
        bob.send_raw(b"PUBLIC \xff\xfe\r\n");
        bob.expect_line("500");

        // Forbidden client commands -> 500.
        bob.send_line("JOINED someone");
        bob.expect_line("500");
        bob.send_line("LEFT someone");
        bob.expect_line("500");

        // Pipelined commands in one write.
        bob.send_raw(b"PUBLIC first\r\nPUBLIC second\r\n");
        bob.expect_line("PUBLIC bob first");
        bob.expect_line("300");
        bob.expect_line("PUBLIC bob second");
        bob.expect_line("300");
        alice.expect_line("PUBLIC bob first");
        alice.expect_line("PUBLIC bob second");

        // Exact 8192 bytes without CRLF causes server to close connection and announce LEFT bob.
        let oversized = vec![b'z'; 8192];
        bob.send_raw(&oversized);
        bob.expect_eof();
        alice.expect_line("LEFT bob");

        alice.send_line("EXIT");
        alice.expect_line("200");
    }

    #[test]
    fn test_concurrent_join_and_username_reuse_after_left() {
        let addr = start_test_server();
        let mut observer = TestClient::connect(addr);
        observer.join("observer");

        let mut c1 = TestClient::connect(addr);
        let mut c2 = TestClient::connect(addr);

        let h1 = thread::spawn(move || {
            c1.send_line("JOIN racer");
            let first = c1.read_line().unwrap();
            let status = if first == "JOINED racer" {
                c1.read_line().unwrap()
            } else {
                first
            };
            (status, c1)
        });
        let h2 = thread::spawn(move || {
            c2.send_line("JOIN racer");
            let first = c2.read_line().unwrap();
            let status = if first == "JOINED racer" {
                c2.read_line().unwrap()
            } else {
                first
            };
            (status, c2)
        });

        let (s1, mut c1) = h1.join().unwrap();
        let (s2, mut c2) = h2.join().unwrap();
        let mut statuses = vec![s1.as_str(), s2.as_str()];
        statuses.sort();
        assert_eq!(statuses, vec!["100", "101"]);

        observer.expect_line("JOINED racer");

        if s1 == "100" {
            c1.send_line("EXIT");
            c1.expect_line("200");
            c2.send_line("EXIT");
            c2.expect_line("200");
        } else {
            c2.send_line("EXIT");
            c2.expect_line("200");
            c1.send_line("EXIT");
            c1.expect_line("200");
        }

        observer.expect_line("LEFT racer");
        observer.send_line("EXIT");
        observer.expect_line("200");
    }
}
