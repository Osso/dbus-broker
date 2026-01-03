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
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    // SASL authentication phase
    if !authenticate(&mut reader, &mut writer).await? {
        return Ok(());
    }

    // Create channel for outgoing messages
    let (tx, mut rx) = mpsc::channel::<Message>(64);
    let handle = broker.register_connection(tx).await;

    info!("Connection {} authenticated", handle.unique_name);

    // Message handling
    let mut read_buf = BytesMut::with_capacity(BUFFER_SIZE);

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

            // Write outgoing messages
            Some(msg) = rx.recv() => {
                let mut write_buf = BytesMut::with_capacity(1024);
                msg.write(&mut write_buf);
                writer.write_all(&write_buf).await?;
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
                    // Accept EXTERNAL auth (we trust the socket credentials)
                    writer.write_all(b"OK 1234567890abcdef1234567890abcdef\r\n").await?;
                    state = AuthState::WaitingForBegin;
                }
            }
            Some(AuthResponse::NegotiateUnixFd) => {
                writer.write_all(b"AGREE_UNIX_FD\r\n").await?;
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
                } else {
                    writer.write_all(b"ERROR\r\n").await?;
                }
            }
        }
    }
}
