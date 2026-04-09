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
