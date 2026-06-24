mod activation;
mod broker;
mod connection;
mod protocol;

#[cfg(test)]
mod tests;

use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use tokio::net::UnixListener;
use tracing::{error, info};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let socket_path = socket_path();
    remove_stale_socket(&socket_path);

    let listener = UnixListener::bind(&socket_path)?;
    info!("Listening on {:?}", socket_path);

    let broker = broker::Broker::new();
    accept_connections(listener, broker).await
}

fn init_tracing() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
}

fn socket_path() -> PathBuf {
    std::env::var("DBUS_BROKER_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/run/user/1000/bus"))
}

fn remove_stale_socket(socket_path: &PathBuf) {
    let _ = std::fs::remove_file(socket_path);
}

async fn accept_connections(listener: UnixListener, broker: broker::Broker) -> anyhow::Result<()> {
    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => spawn_connection(stream, broker.clone()),
            Err(error) => error!("Accept error: {}", error),
        }
    }
}

fn spawn_connection(stream: tokio::net::UnixStream, broker: broker::Broker) {
    let fd = stream.as_raw_fd();
    enable_passcred(fd);
    let uid = peer_uid(fd);

    tokio::spawn(async move {
        if let Err(error) = connection::handle_connection_with_uid(stream, broker, uid).await {
            error!("Connection error: {}", error);
        }
    });
}

fn enable_passcred(fd: std::os::unix::io::RawFd) {
    unsafe {
        let enable: libc::c_int = 1;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PASSCRED,
            &enable as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

fn peer_uid(fd: std::os::unix::io::RawFd) -> u32 {
    unsafe {
        let mut cred: libc::ucred = std::mem::zeroed();
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let ret = libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            &mut cred as *mut _ as *mut libc::c_void,
            &mut len,
        );
        if ret == 0 { cred.uid } else { libc::getuid() }
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;
    use crate::protocol::{Message, MessageBuilder, MessageType};
    use bytes::BytesMut;
    use std::os::unix::io::AsRawFd;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;

    fn parse_messages(buf: &[u8]) -> Vec<Message> {
        let mut bytes = BytesMut::from(buf);
        let mut messages = Vec::new();
        while let Some(message) = Message::parse(&mut bytes).unwrap() {
            messages.push(message);
        }
        messages
    }

    async fn authenticate_and_send_hello(client: &mut UnixStream) -> Vec<u8> {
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
        response.truncate(read);
        response
    }

    fn strip_auth_reply(response: &[u8]) -> &[u8] {
        let auth_end = response
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|pos| pos + 2)
            .expect("auth OK line");
        &response[auth_end..]
    }

    #[test]
    fn socket_path_uses_env_or_default() {
        unsafe {
            std::env::remove_var("DBUS_BROKER_SOCKET");
        }
        assert_eq!(socket_path(), PathBuf::from("/run/user/1000/bus"));

        unsafe {
            std::env::set_var("DBUS_BROKER_SOCKET", "/tmp/dbus-test-bus");
        }
        assert_eq!(socket_path(), PathBuf::from("/tmp/dbus-test-bus"));
        unsafe {
            std::env::remove_var("DBUS_BROKER_SOCKET");
        }
    }

    #[test]
    fn remove_stale_socket_ignores_missing_and_removes_existing_file() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_path_buf();
        drop(file);

        remove_stale_socket(&path);
        assert!(!path.exists());
        remove_stale_socket(&path);
    }

    #[test]
    fn peer_uid_reads_unix_peer_credentials() {
        let (client, server) = std::os::unix::net::UnixStream::pair().unwrap();
        let uid = peer_uid(server.as_raw_fd());

        assert_eq!(uid, unsafe { libc::getuid() });
        drop(client);
        drop(server);
    }

    #[tokio::test]
    async fn spawn_connection_handles_authenticated_hello() {
        let broker = broker::Broker::new();
        let (mut client, server) = UnixStream::pair().unwrap();
        spawn_connection(server, broker);

        let response = authenticate_and_send_hello(&mut client).await;
        let messages = parse_messages(strip_auth_reply(&response));
        assert!(messages.iter().any(|message| {
            message.header.message_type == MessageType::MethodReturn
                && message
                    .read_body_string()
                    .is_some_and(|name| name.starts_with(":1."))
        }));

        client.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn accept_connections_accepts_and_spawns_client() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bus");
        let listener = UnixListener::bind(&path).unwrap();
        let task = tokio::spawn(accept_connections(listener, broker::Broker::new()));
        let mut client = UnixStream::connect(&path).await.unwrap();

        let response = authenticate_and_send_hello(&mut client).await;
        let messages = parse_messages(strip_auth_reply(&response));
        assert!(messages.iter().any(|message| {
            message.header.message_type == MessageType::MethodReturn
                && message
                    .read_body_string()
                    .is_some_and(|name| name.starts_with(":1."))
        }));

        client.shutdown().await.unwrap();
        task.abort();
    }
}
