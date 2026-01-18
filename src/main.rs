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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let socket_path = std::env::var("DBUS_BROKER_SOCKET")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/run/user/1000/bus"));

    // Remove stale socket
    let _ = std::fs::remove_file(&socket_path);

    let listener = UnixListener::bind(&socket_path)?;
    info!("Listening on {:?}", socket_path);

    let broker = broker::Broker::new();

    fn get_peer_uid(fd: std::os::unix::io::RawFd) -> u32 {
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
            if ret == 0 {
                cred.uid
            } else {
                // Fallback to current process UID
                libc::getuid()
            }
        }
    }

    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                // Enable SO_PASSCRED for credential passing (required by libdbus)
                let fd = stream.as_raw_fd();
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

                // Get peer credentials
                let uid = get_peer_uid(fd);

                let broker = broker.clone();
                tokio::spawn(async move {
                    if let Err(e) = connection::handle_connection_with_uid(stream, broker, uid).await {
                        error!("Connection error: {}", e);
                    }
                });
            }
            Err(e) => {
                error!("Accept error: {}", e);
            }
        }
    }
}
