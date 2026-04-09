mod bus_methods;
mod match_rule;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::sync::{RwLock, mpsc};
use tracing::info;

use crate::activation::{ServiceFile, ServiceRegistry};
use crate::protocol::{Message, MessageBuilder, MessageType};

pub type ConnectionId = u32;
pub use match_rule::MatchRule;

#[derive(Clone)]
pub struct Broker {
    inner: Arc<BrokerInner>,
}

struct BrokerInner {
    connections: RwLock<HashMap<ConnectionId, ConnectionHandle>>,
    names: RwLock<HashMap<String, ConnectionId>>,
    hello_received: RwLock<HashSet<ConnectionId>>,
    match_rules: RwLock<HashMap<ConnectionId, Vec<MatchRule>>>,
    services: RwLock<ServiceRegistry>,
    next_connection_id: AtomicU32,
    next_serial: AtomicU32,
    bus_id: String,
}

#[derive(Clone)]
pub struct ConnectionHandle {
    pub id: ConnectionId,
    pub unique_name: String,
    pub tx: mpsc::Sender<Message>,
    pub uid: u32,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(BrokerInner {
                connections: RwLock::new(HashMap::new()),
                names: RwLock::new(HashMap::new()),
                hello_received: RwLock::new(HashSet::new()),
                match_rules: RwLock::new(HashMap::new()),
                services: RwLock::new(ServiceRegistry::new()),
                next_connection_id: AtomicU32::new(1),
                next_serial: AtomicU32::new(1),
                bus_id: generate_bus_id(),
            }),
        }
    }

    /// Register an activatable service (for testing or manual registration)
    pub async fn register_activatable_service(&self, service: ServiceFile) {
        let mut services = self.inner.services.write().await;
        services.add_service(service);
    }

    /// Check if a service is activatable
    pub async fn is_activatable(&self, name: &str) -> bool {
        let services = self.inner.services.read().await;
        services.get_service(name).is_some()
    }

    /// Create a test connection (for unit tests)
    #[cfg(test)]
    pub async fn create_test_connection(&self) -> (ConnectionHandle, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(64);
        // Use current process UID for test connections
        let uid = unsafe { libc::getuid() };
        let handle = self.register_connection_with_uid(tx, uid).await;
        (handle, rx)
    }

    pub async fn register_connection(&self, tx: mpsc::Sender<Message>) -> ConnectionHandle {
        // Default to current process UID (in production, this would come from socket credentials)
        let uid = unsafe { libc::getuid() };
        self.register_connection_with_uid(tx, uid).await
    }

    pub async fn register_connection_with_uid(
        &self,
        tx: mpsc::Sender<Message>,
        uid: u32,
    ) -> ConnectionHandle {
        let id = self
            .inner
            .next_connection_id
            .fetch_add(1, Ordering::Relaxed);
        let unique_name = format!(":1.{}", id);

        let handle = ConnectionHandle {
            id,
            unique_name: unique_name.clone(),
            tx,
            uid,
        };

        self.inner
            .connections
            .write()
            .await
            .insert(id, handle.clone());

        info!(
            "Registered connection {} as {} (uid={})",
            id, unique_name, uid
        );
        handle
    }

    pub async fn unregister_connection(&self, id: ConnectionId) {
        let mut connections = self.inner.connections.write().await;
        if let Some(handle) = connections.remove(&id) {
            info!("Unregistered connection {}", handle.unique_name);

            // Remove any owned names
            let mut names = self.inner.names.write().await;
            names.retain(|_, owner| *owner != id);
        }
    }

    pub async fn request_name(&self, conn_id: ConnectionId, name: &str) -> NameRequestResult {
        let mut names = self.inner.names.write().await;

        if let Some(&owner) = names.get(name) {
            if owner == conn_id {
                NameRequestResult::AlreadyOwner
            } else {
                NameRequestResult::NameExists
            }
        } else {
            names.insert(name.to_string(), conn_id);
            info!("Connection {} acquired name {}", conn_id, name);
            NameRequestResult::PrimaryOwner
        }
    }

    pub async fn release_name(&self, conn_id: ConnectionId, name: &str) -> bool {
        let mut names = self.inner.names.write().await;
        if let Some(&owner) = names.get(name) {
            if owner == conn_id {
                names.remove(name);
                return true;
            }
        }
        false
    }

    pub async fn route_message(&self, sender_id: ConnectionId, msg: Message) {
        let destination = msg.destination();

        match destination {
            Some(dest) if dest == "org.freedesktop.DBus" => {
                self.handle_bus_message(sender_id, msg).await;
            }
            Some(dest) => {
                self.send_to_destination(&dest, msg).await;
            }
            None => {
                // Broadcast signal
                if msg.header.message_type == MessageType::Signal {
                    self.broadcast_signal(sender_id, msg).await;
                }
            }
        }
    }

    async fn send_to_destination(&self, dest: &str, msg: Message) {
        let connections = self.inner.connections.read().await;
        let names = self.inner.names.read().await;

        // Check if destination is a unique name
        let conn_id = if dest.starts_with(':') {
            connections
                .values()
                .find(|c| c.unique_name == dest)
                .map(|c| c.id)
        } else {
            names.get(dest).copied()
        };

        if let Some(id) = conn_id {
            if let Some(handle) = connections.get(&id) {
                let _ = handle.tx.send(msg).await;
            }
        }
    }

    async fn broadcast_signal(&self, sender_id: ConnectionId, msg: Message) {
        let connections = self.inner.connections.read().await;
        for (id, handle) in connections.iter() {
            if *id != sender_id {
                let _ = handle.tx.send(msg.clone()).await;
            }
        }
    }

    async fn emit_name_owner_changed(&self, name: &str, old_owner: &str, new_owner: &str) {
        self.emit_name_owner_changed_except(name, old_owner, new_owner, 0)
            .await;
    }

    async fn emit_name_owner_changed_except(
        &self,
        name: &str,
        old_owner: &str,
        new_owner: &str,
        except_conn: ConnectionId,
    ) {
        let signal = self.build_name_owner_changed_signal(name, old_owner, new_owner);

        // Broadcast to all connections that have called Hello, except one
        let hello_received = self.inner.hello_received.read().await;
        let connections = self.inner.connections.read().await;
        let match_rules = self.inner.match_rules.read().await;

        for conn_id in hello_received.iter() {
            if *conn_id != except_conn {
                // Check if this connection should receive the signal based on match rules
                if self.should_receive_signal(*conn_id, &signal, &match_rules) {
                    if let Some(handle) = connections.get(conn_id) {
                        let _ = handle.tx.send(signal.clone()).await;
                    }
                }
            }
        }
    }

    fn should_receive_signal(
        &self,
        conn_id: ConnectionId,
        signal: &Message,
        match_rules: &HashMap<ConnectionId, Vec<MatchRule>>,
    ) -> bool {
        // If the connection has never called AddMatch, they receive all signals (default behavior)
        let Some(rules) = match_rules.get(&conn_id) else {
            return true;
        };

        // If they've opted into filtering (called AddMatch), check their rules
        // Empty rules = receive nothing (they removed all their rules)
        if rules.is_empty() {
            return false;
        }

        // Check if any rule matches
        rules.iter().any(|rule| rule.matches(signal))
    }

    async fn emit_name_owner_changed_to(
        &self,
        name: &str,
        old_owner: &str,
        new_owner: &str,
        to_conn: ConnectionId,
    ) {
        let signal = self.build_name_owner_changed_signal(name, old_owner, new_owner);

        let connections = self.inner.connections.read().await;
        if let Some(handle) = connections.get(&to_conn) {
            let _ = handle.tx.send(signal).await;
        }
    }

    fn build_name_owner_changed_signal(
        &self,
        name: &str,
        old_owner: &str,
        new_owner: &str,
    ) -> Message {
        MessageBuilder::signal()
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("NameOwnerChanged")
            .sender("org.freedesktop.DBus")
            .serial(self.next_serial())
            .arg_string(name)
            .arg_string(old_owner)
            .arg_string(new_owner)
            .build()
    }

    async fn send_error(&self, conn_id: ConnectionId, reply_serial: u32, error_name: &str) {
        let response = MessageBuilder::error()
            .serial(self.next_serial())
            .reply_serial(reply_serial)
            .error_name(error_name)
            .build();

        self.send_to_connection(conn_id, response).await;
    }

    async fn send_to_connection(&self, conn_id: ConnectionId, msg: Message) {
        let connections = self.inner.connections.read().await;
        if let Some(handle) = connections.get(&conn_id) {
            let _ = handle.tx.send(msg).await;
        }
    }

    fn next_serial(&self) -> u32 {
        self.inner.next_serial.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NameRequestResult {
    PrimaryOwner = 1,
    InQueue = 2,
    NameExists = 3,
    AlreadyOwner = 4,
}

/// Generate a unique bus ID (similar to UUID format)
fn generate_bus_id() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};

    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);

    // Create a hex string from timestamp and some additional uniqueness
    format!("{:032x}", timestamp)
}
