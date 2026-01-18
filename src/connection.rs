use bytes::BytesMut;
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::broker::Broker;
use crate::protocol::{parse_auth_line, AuthResponse, AuthState, Message};

const BUFFER_SIZE: usize = 64 * 1024;

pub async fn handle_connection(stream: UnixStream, broker: Broker) -> io::Result<()> {
    // Default to current process UID
    let uid = unsafe { libc::getuid() };
    handle_connection_with_uid(stream, broker, uid).await
}

pub async fn handle_connection_with_uid(stream: UnixStream, broker: Broker, uid: u32) -> io::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // SASL authentication phase
    if !authenticate(&mut reader, &mut writer).await? {
        return Ok(());
    }

    // Create channel for outgoing messages
    let (tx, mut rx) = mpsc::channel::<Message>(64);
    let handle = broker.register_connection_with_uid(tx, uid).await;

    info!("Connection {} authenticated", handle.unique_name);

    // Message handling - start with any data already buffered during auth
    // (client may send BEGIN + Hello in same packet)
    let mut read_buf = BytesMut::with_capacity(BUFFER_SIZE);
    let buffered = reader.buffer();
    if !buffered.is_empty() {
        debug!("Found {} bytes buffered from auth phase", buffered.len());
        read_buf.extend_from_slice(buffered);
        reader.consume(buffered.len());
    }

    // Process any messages already in buffer (from auth phase)
    while let Some(msg) = Message::parse(&mut read_buf)? {
        debug!("Received {:?} from {} (from auth buffer)", msg.header.message_type, handle.unique_name);
        broker.route_message(handle.id, msg).await;
    }

    // Flush any responses queued during buffer processing
    while let Ok(msg) = rx.try_recv() {
        let mut write_buf = BytesMut::with_capacity(1024);
        msg.write(&mut write_buf);
        debug!("Sending {:?} ({} bytes, from initial flush)", msg.header.message_type, write_buf.len());

        // Batch any additional pending messages
        while let Ok(additional_msg) = rx.try_recv() {
            additional_msg.write(&mut write_buf);
            debug!("Batching {:?} ({} total bytes)", additional_msg.header.message_type, write_buf.len());
        }

        writer.write_all(&write_buf).await?;
        writer.flush().await?;
    }

    loop {
        tokio::select! {
            // Read incoming messages
            result = reader.read_buf(&mut read_buf) => {
                let n = result?;
                if n == 0 {
                    break; // Connection closed
                }

                // Try to parse complete messages
                while let Some(msg) = Message::parse(&mut read_buf)? {
                    debug!("Received {:?} from {}", msg.header.message_type, handle.unique_name);
                    broker.route_message(handle.id, msg).await;
                }
            }

            // Write outgoing messages - batch multiple messages into single write
            Some(msg) = rx.recv() => {
                let mut write_buf = BytesMut::with_capacity(1024);
                msg.write(&mut write_buf);
                debug!("Sending {:?} ({} bytes): {:02x?}", msg.header.message_type, write_buf.len(), &write_buf[..write_buf.len().min(64)]);

                // Collect any additional pending messages to batch them together
                while let Ok(additional_msg) = rx.try_recv() {
                    additional_msg.write(&mut write_buf);
                    debug!("Batching {:?} ({} total bytes)", additional_msg.header.message_type, write_buf.len());
                }

                writer.write_all(&write_buf).await?;
                writer.flush().await?;
            }
        }
    }

    broker.unregister_connection(handle.id).await;
    Ok(())
}

async fn authenticate<R, W>(reader: &mut R, writer: &mut W) -> io::Result<bool>
where
    R: AsyncBufReadExt + Unpin,
    W: AsyncWriteExt + Unpin,
{
    let mut state = AuthState::WaitingForAuth;
    let mut line = String::new();
    let mut supports_unix_fd = false;

    // Read the NUL byte that starts D-Bus auth
    let mut nul = [0u8; 1];
    reader.read_exact(&mut nul).await?;
    if nul[0] != 0 {
        warn!("Expected NUL byte at start of auth");
        return Ok(false);
    }

    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Ok(false);
        }

        debug!("Auth: received {:?}", line.trim());

        match parse_auth_line(&line) {
            Some(AuthResponse::AuthExternal) | Some(AuthResponse::AuthAnonymous) => {
                if state == AuthState::WaitingForAuth {
                    // Accept EXTERNAL auth with UID (we trust the socket credentials)
                    // Generate a unique server GUID based on timestamp
                    let guid = generate_guid();
                    let response = format!("OK {}\r\n", guid);
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    state = AuthState::WaitingForBegin;
                }
            }
            Some(AuthResponse::AuthExternalNoUid) => {
                // Two-step auth: request DATA with the UID
                if state == AuthState::WaitingForAuth {
                    writer.write_all(b"DATA\r\n").await?;
                    writer.flush().await?;
                    // Stay in WaitingForAuth to receive the DATA response
                }
            }
            Some(AuthResponse::Data) => {
                // DATA command with UID for two-step EXTERNAL auth - respond with OK
                if state == AuthState::WaitingForAuth {
                    let guid = generate_guid();
                    let response = format!("OK {}\r\n", guid);
                    writer.write_all(response.as_bytes()).await?;
                    writer.flush().await?;
                    state = AuthState::WaitingForBegin;
                }
            }
            Some(AuthResponse::NegotiateUnixFd) => {
                // Agree to UNIX_FD negotiation (even though we don't fully support it yet)
                writer.write_all(b"AGREE_UNIX_FD\r\n").await?;
                writer.flush().await?;
                supports_unix_fd = true;
            }
            Some(AuthResponse::Begin) => {
                if state == AuthState::WaitingForBegin {
                    debug!("Auth complete, unix_fd={}", supports_unix_fd);
                    return Ok(true);
                }
            }
            None => {
                if line.trim() == "AUTH" {
                    // List available mechanisms
                    writer.write_all(b"REJECTED EXTERNAL\r\n").await?;
                    writer.flush().await?;
                } else {
                    writer.write_all(b"ERROR\r\n").await?;
                    writer.flush().await?;
                }
            }
        }
    }
}

/// Generate a unique 32-character hex GUID for the D-Bus server
fn generate_guid() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);

    // Mix timestamp with process ID for uniqueness
    let pid = std::process::id() as u128;
    let mixed = timestamp ^ (pid << 64);

    format!("{:032x}", mixed)
}
