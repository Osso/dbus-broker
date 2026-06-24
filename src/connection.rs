use bytes::BytesMut;
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::broker::{Broker, ConnectionHandle};
use crate::protocol::{AuthResponse, AuthState, Message, MessageType, parse_auth_line};

const BUFFER_SIZE: usize = 64 * 1024;
const WRITE_BUFFER_SIZE: usize = 1024;

pub async fn handle_connection(stream: UnixStream, broker: Broker) -> io::Result<()> {
    let uid = unsafe { libc::getuid() };
    handle_connection_with_uid(stream, broker, uid).await
}

pub async fn handle_connection_with_uid(
    stream: UnixStream,
    broker: Broker,
    uid: u32,
) -> io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    if !authenticate(&mut reader, &mut writer).await? {
        return Ok(());
    }

    let (tx, mut rx) = mpsc::channel::<Message>(64);
    let handle = broker.register_connection_with_uid(tx, uid).await;
    info!("Connection {} authenticated", handle.unique_name);

    let mut read_buf = initial_read_buffer(&mut reader);
    route_buffered_messages(&broker, &handle, &mut read_buf, true).await?;
    flush_pending_messages(&mut writer, &mut rx, true).await?;
    connection_loop(
        &broker,
        &handle,
        &mut reader,
        &mut writer,
        &mut rx,
        &mut read_buf,
    )
    .await?;

    broker.unregister_connection(handle.id).await;
    Ok(())
}

fn initial_read_buffer(reader: &mut BufReader<OwnedReadHalf>) -> BytesMut {
    let mut read_buf = BytesMut::with_capacity(BUFFER_SIZE);
    let buffered = reader.buffer();
    if buffered.is_empty() {
        return read_buf;
    }

    debug!("Found {} bytes buffered from auth phase", buffered.len());
    read_buf.extend_from_slice(buffered);
    reader.consume(buffered.len());
    read_buf
}

async fn connection_loop(
    broker: &Broker,
    handle: &ConnectionHandle,
    reader: &mut BufReader<OwnedReadHalf>,
    writer: &mut OwnedWriteHalf,
    rx: &mut mpsc::Receiver<Message>,
    read_buf: &mut BytesMut,
) -> io::Result<()> {
    loop {
        tokio::select! {
            result = reader.read_buf(read_buf) => {
                let bytes_read = result?;
                if bytes_read == 0 {
                    return Ok(());
                }

                route_buffered_messages(broker, handle, read_buf, false).await?;
            }
            Some(msg) = rx.recv() => {
                write_message_batch(writer, rx, msg, false).await?;
            }
        }
    }
}

async fn route_buffered_messages(
    broker: &Broker,
    handle: &ConnectionHandle,
    read_buf: &mut BytesMut,
    from_auth_buffer: bool,
) -> io::Result<()> {
    while let Some(msg) = Message::parse(read_buf)? {
        log_received_message(
            msg.header.message_type,
            &handle.unique_name,
            from_auth_buffer,
        );
        broker.route_message(handle.id, msg).await;
    }

    Ok(())
}

fn log_received_message(message_type: MessageType, unique_name: &str, from_auth_buffer: bool) {
    if from_auth_buffer {
        debug!(
            "Received {:?} from {} (from auth buffer)",
            message_type, unique_name
        );
        return;
    }

    debug!("Received {:?} from {}", message_type, unique_name);
}

async fn flush_pending_messages(
    writer: &mut OwnedWriteHalf,
    rx: &mut mpsc::Receiver<Message>,
    initial_flush: bool,
) -> io::Result<()> {
    while let Ok(msg) = rx.try_recv() {
        write_message_batch(writer, rx, msg, initial_flush).await?;
    }

    Ok(())
}

async fn write_message_batch(
    writer: &mut OwnedWriteHalf,
    rx: &mut mpsc::Receiver<Message>,
    msg: Message,
    initial_flush: bool,
) -> io::Result<()> {
    let mut write_buf = BytesMut::with_capacity(WRITE_BUFFER_SIZE);
    msg.write(&mut write_buf);
    log_outgoing_message(&msg, &write_buf, initial_flush);

    while let Ok(additional_msg) = rx.try_recv() {
        additional_msg.write(&mut write_buf);
        debug!(
            "Batching {:?} ({} total bytes)",
            additional_msg.header.message_type,
            write_buf.len()
        );
    }

    writer.write_all(&write_buf).await?;
    writer.flush().await
}

fn log_outgoing_message(msg: &Message, write_buf: &BytesMut, initial_flush: bool) {
    if initial_flush {
        debug!(
            "Sending {:?} ({} bytes, from initial flush)",
            msg.header.message_type,
            write_buf.len()
        );
        return;
    }

    debug!(
        "Sending {:?} ({} bytes): {:02x?}",
        msg.header.message_type,
        write_buf.len(),
        &write_buf[..write_buf.len().min(64)]
    );
}

async fn authenticate<R, W>(reader: &mut R, writer: &mut W) -> io::Result<bool>
where
    R: AsyncBufReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut state = AuthState::WaitingForAuth;
    let mut supports_unix_fd = false;

    if !read_auth_nul(reader).await? {
        warn!("Expected NUL byte at start of auth");
        return Ok(false);
    }

    loop {
        let Some(line) = read_auth_line(reader).await? else {
            return Ok(false);
        };

        debug!("Auth: received {:?}", line.trim());
        if is_authenticated(&line, &mut state, &mut supports_unix_fd, writer).await? {
            debug!("Auth complete, unix_fd={}", supports_unix_fd);
            return Ok(true);
        }
    }
}

async fn read_auth_nul<R>(reader: &mut R) -> io::Result<bool>
where
    R: AsyncReadExt + Unpin,
{
    let mut nul = [0u8; 1];
    reader.read_exact(&mut nul).await?;
    Ok(nul[0] == 0)
}

async fn read_auth_line<R>(reader: &mut R) -> io::Result<Option<String>>
where
    R: AsyncBufReadExt + Unpin,
{
    let mut line = String::new();
    let bytes_read = reader.read_line(&mut line).await?;
    if bytes_read == 0 {
        return Ok(None);
    }

    Ok(Some(line))
}

async fn is_authenticated<W>(
    line: &str,
    state: &mut AuthState,
    supports_unix_fd: &mut bool,
    writer: &mut W,
) -> io::Result<bool>
where
    W: AsyncWriteExt + Unpin,
{
    match parse_auth_line(line) {
        Some(AuthResponse::AuthExternal) | Some(AuthResponse::AuthAnonymous) => {
            accept_auth_if_waiting(state, writer).await?;
        }
        Some(AuthResponse::AuthExternalNoUid) => {
            request_auth_data_if_waiting(state, writer).await?;
        }
        Some(AuthResponse::Data) => {
            accept_auth_if_waiting(state, writer).await?;
        }
        Some(AuthResponse::NegotiateUnixFd) => {
            send_auth_reply(writer, b"AGREE_UNIX_FD\r\n").await?;
            *supports_unix_fd = true;
        }
        Some(AuthResponse::Begin) => {
            return Ok(*state == AuthState::WaitingForBegin);
        }
        None => {
            send_invalid_auth_reply(writer, line).await?;
        }
    }

    Ok(false)
}

async fn accept_auth_if_waiting<W>(state: &mut AuthState, writer: &mut W) -> io::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    if *state != AuthState::WaitingForAuth {
        return Ok(());
    }

    let response = format!("OK {}\r\n", generate_guid());
    send_auth_reply(writer, response.as_bytes()).await?;
    *state = AuthState::WaitingForBegin;
    Ok(())
}

async fn request_auth_data_if_waiting<W>(state: &AuthState, writer: &mut W) -> io::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    if *state != AuthState::WaitingForAuth {
        return Ok(());
    }

    send_auth_reply(writer, b"DATA\r\n").await
}

async fn send_invalid_auth_reply<W>(writer: &mut W, line: &str) -> io::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    if line.trim() == "AUTH" {
        return send_auth_reply(writer, b"REJECTED EXTERNAL\r\n").await;
    }

    send_auth_reply(writer, b"ERROR\r\n").await
}

async fn send_auth_reply<W>(writer: &mut W, bytes: &[u8]) -> io::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    writer.write_all(bytes).await?;
    writer.flush().await
}

fn generate_guid() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);

    let pid = std::process::id() as u128;
    let mixed = timestamp ^ (pid << 64);

    format!("{:032x}", mixed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::MessageBuilder;
    use tokio::io::{AsyncWriteExt, BufReader};

    fn parse_messages(buf: &[u8]) -> Vec<Message> {
        let mut bytes = BytesMut::from(buf);
        let mut messages = Vec::new();
        while let Some(message) = Message::parse(&mut bytes).unwrap() {
            messages.push(message);
        }
        messages
    }

    #[tokio::test]
    async fn authenticate_accepts_external_and_begin() {
        let input = b"\0AUTH EXTERNAL 31303030\r\nBEGIN\r\n";
        let mut reader = BufReader::new(&input[..]);
        let mut writer = Vec::new();

        assert!(authenticate(&mut reader, &mut writer).await.unwrap());

        let output = String::from_utf8(writer).unwrap();
        assert!(output.starts_with("OK "));
        assert!(output.ends_with("\r\n"));
    }

    #[tokio::test]
    async fn authenticate_rejects_missing_initial_nul() {
        let input = b"AUTH EXTERNAL 31303030\r\nBEGIN\r\n";
        let mut reader = BufReader::new(&input[..]);
        let mut writer = Vec::new();

        assert!(!authenticate(&mut reader, &mut writer).await.unwrap());
        assert!(writer.is_empty());
    }

    #[tokio::test]
    async fn authenticate_handles_data_negotiation_and_invalid_lines() {
        let input = b"\0AUTH\r\nDATA\r\nNEGOTIATE_UNIX_FD\r\nWHAT\r\nBEGIN\r\n";
        let mut reader = BufReader::new(&input[..]);
        let mut writer = Vec::new();

        assert!(authenticate(&mut reader, &mut writer).await.unwrap());

        let output = String::from_utf8(writer).unwrap();
        assert!(output.contains("OK "));
        assert!(output.contains("AGREE_UNIX_FD\r\n"));
        assert!(output.contains("ERROR\r\n"));
    }

    #[tokio::test]
    async fn authenticate_requests_data_for_external_without_uid() {
        let input = b"\0AUTH EXTERNAL\r\nDATA\r\nBEGIN\r\n";
        let mut reader = BufReader::new(&input[..]);
        let mut writer = Vec::new();

        assert!(authenticate(&mut reader, &mut writer).await.unwrap());

        let output = String::from_utf8(writer).unwrap();
        assert!(output.starts_with("DATA\r\nOK "));
    }

    #[tokio::test]
    async fn handle_connection_authenticates_and_routes_hello() {
        let broker = Broker::new();
        let (mut client, server) = UnixStream::pair().unwrap();
        let task = tokio::spawn(handle_connection_with_uid(server, broker, 1000));

        client
            .write_all(b"\0AUTH EXTERNAL 31303030\r\nBEGIN\r\n")
            .await
            .unwrap();

        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        let mut request = BytesMut::new();
        hello.write(&mut request);
        client.write_all(&request).await.unwrap();

        let mut response = vec![0; 4096];
        let read = client.read(&mut response).await.unwrap();
        let response = &response[..read];
        let auth_end = response
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|pos| pos + 2)
            .expect("auth OK line");
        let auth_reply = std::str::from_utf8(&response[..auth_end]).unwrap();
        assert!(auth_reply.starts_with("OK "));

        let messages = parse_messages(&response[auth_end..]);
        assert!(messages.iter().any(|message| {
            message.header.message_type == MessageType::MethodReturn
                && message
                    .read_body_string()
                    .is_some_and(|name| name.starts_with(":1."))
        }));

        client.shutdown().await.unwrap();
        task.await.unwrap().unwrap();
    }
}
