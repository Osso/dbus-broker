mod broker;
mod connection;
mod protocol;

#[cfg(test)]
mod tests;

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

    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                let broker = broker.clone();
                tokio::spawn(async move {
                    if let Err(e) = connection::handle_connection(stream, broker).await {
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
