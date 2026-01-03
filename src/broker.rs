use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, warn};

use crate::protocol::{Message, MessageBuilder, MessageType};

pub type ConnectionId = u32;

#[derive(Clone)]
pub struct Broker {
    inner: Arc<BrokerInner>,
}

struct BrokerInner {
    connections: RwLock<HashMap<ConnectionId, ConnectionHandle>>,
    names: RwLock<HashMap<String, ConnectionId>>,
    hello_received: RwLock<HashSet<ConnectionId>>,
    next_connection_id: AtomicU32,
    next_serial: AtomicU32,
}

#[derive(Clone)]
pub struct ConnectionHandle {
    pub id: ConnectionId,
    pub unique_name: String,
    pub tx: mpsc::Sender<Message>,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(BrokerInner {
                connections: RwLock::new(HashMap::new()),
                names: RwLock::new(HashMap::new()),
                hello_received: RwLock::new(HashSet::new()),
                next_connection_id: AtomicU32::new(1),
                next_serial: AtomicU32::new(1),
            }),
        }
    }

    /// Create a test connection (for unit tests)
    #[cfg(test)]
    pub async fn create_test_connection(&self) -> (ConnectionHandle, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(64);
        let handle = self.register_connection(tx).await;
        (handle, rx)
    }

    pub async fn register_connection(&self, tx: mpsc::Sender<Message>) -> ConnectionHandle {
        let id = self.inner.next_connection_id.fetch_add(1, Ordering::Relaxed);
        let unique_name = format!(":1.{}", id);

        let handle = ConnectionHandle {
            id,
            unique_name: unique_name.clone(),
            tx,
        };

        self.inner
            .connections
            .write()
            .await
            .insert(id, handle.clone());

        info!("Registered connection {} as {}", id, unique_name);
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

    async fn handle_bus_message(&self, sender_id: ConnectionId, msg: Message) {
        let interface = msg.interface();
        let member = msg.member();
        let serial = msg.header.serial;

        debug!("Bus message from {}: interface={:?} member={:?}", sender_id, interface, member);

        // Handle Introspectable interface
        if interface.as_deref() == Some("org.freedesktop.DBus.Introspectable") {
            if member.as_deref() == Some("Introspect") {
                self.handle_introspect(sender_id, serial).await;
                return;
            }
        }

        match member.as_deref() {
            Some("Hello") => self.handle_hello(sender_id, serial).await,
            Some("RequestName") => self.handle_request_name(sender_id, serial, &msg).await,
            Some("ReleaseName") => self.handle_release_name(sender_id, serial, &msg).await,
            Some("GetNameOwner") => self.handle_get_name_owner(sender_id, serial, &msg).await,
            Some("ListNames") => self.handle_list_names(sender_id, serial).await,
            Some("NameHasOwner") => self.handle_name_has_owner(sender_id, serial, &msg).await,
            Some(other) => {
                warn!("Unknown bus method: {}", other);
                self.send_error(
                    sender_id,
                    serial,
                    "org.freedesktop.DBus.Error.UnknownMethod",
                ).await;
            }
            None => {
                self.send_error(
                    sender_id,
                    serial,
                    "org.freedesktop.DBus.Error.Failed",
                ).await;
            }
        }
    }

    async fn handle_hello(&self, sender_id: ConnectionId, serial: u32) {
        // Check if Hello was already called
        {
            let hello_received = self.inner.hello_received.read().await;
            if hello_received.contains(&sender_id) {
                self.send_error(
                    sender_id,
                    serial,
                    "org.freedesktop.DBus.Error.Failed",
                ).await;
                return;
            }
        }

        // Get unique name
        let unique_name = {
            let connections = self.inner.connections.read().await;
            connections.get(&sender_id).map(|c| c.unique_name.clone())
        };

        if let Some(ref name) = unique_name {
            // Emit NameOwnerChanged BEFORE marking as hello_received
            // so this connection doesn't receive its own signal
            self.emit_name_owner_changed(name, "", name).await;

            // Mark as received (now this connection will receive future signals)
            self.inner.hello_received.write().await.insert(sender_id);

            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_string(name)
                .build();

            self.send_to_connection(sender_id, response).await;
            info!("Hello from connection {}: assigned {}", sender_id, name);
        }
    }

    async fn handle_request_name(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        // Parse arguments: STRING name, UINT32 flags
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Get flags (simplified - we just read the uint32 after the string)
        let flags = msg.read_body_uint32_at_offset(name.len() + 5); // 4 bytes len + string + NUL
        let do_not_queue = flags.map(|f| f & 0x4 != 0).unwrap_or(false);

        // Get sender's unique name for the signal
        let sender_unique_name = {
            let connections = self.inner.connections.read().await;
            connections.get(&sender_id).map(|c| c.unique_name.clone())
        };

        let result = self.request_name(sender_id, &name).await;

        // Convert to D-Bus result code
        let code = match result {
            NameRequestResult::PrimaryOwner => 1,
            NameRequestResult::InQueue => {
                if do_not_queue {
                    3 // EXISTS
                } else {
                    2 // IN_QUEUE
                }
            }
            NameRequestResult::NameExists => 3,
            NameRequestResult::AlreadyOwner => 4,
        };

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(code)
            .build();

        self.send_to_connection(sender_id, response).await;

        // Emit NameOwnerChanged if we became owner (to everyone except caller)
        if code == 1 {
            if let Some(ref owner) = sender_unique_name {
                self.emit_name_owner_changed_except(&name, "", owner, sender_id).await;
            }
        }
    }

    async fn handle_release_name(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Get sender's unique name for the signal
        let sender_unique_name = {
            let connections = self.inner.connections.read().await;
            connections.get(&sender_id).map(|c| c.unique_name.clone())
        };

        let released = self.release_name(sender_id, &name).await;

        // DBUS_RELEASE_NAME_REPLY_RELEASED = 1
        // DBUS_RELEASE_NAME_REPLY_NON_EXISTENT = 2
        // DBUS_RELEASE_NAME_REPLY_NOT_OWNER = 3
        let code = if released {
            1
        } else {
            // Check if name exists at all
            let names = self.inner.names.read().await;
            if names.contains_key(&name) {
                3 // NOT_OWNER
            } else {
                3 // NOT_OWNER (we don't track non-existent separately)
            }
        };

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(code)
            .build();

        self.send_to_connection(sender_id, response).await;

        // Emit NameOwnerChanged if we released (to everyone except caller)
        if released {
            if let Some(ref old_owner) = sender_unique_name {
                self.emit_name_owner_changed_except(&name, old_owner, "", sender_id).await;
            }
        }
    }

    async fn handle_get_name_owner(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Special case: org.freedesktop.DBus is always owned by the bus
        if name == "org.freedesktop.DBus" {
            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_string("org.freedesktop.DBus")
                .build();
            self.send_to_connection(sender_id, response).await;
            return;
        }

        // Check if it's a unique name
        if name.starts_with(':') {
            let connections = self.inner.connections.read().await;
            let exists = connections.values().any(|c| c.unique_name == name);
            if exists {
                let response = MessageBuilder::method_return()
                    .serial(self.next_serial())
                    .reply_serial(serial)
                    .arg_string(&name)
                    .build();
                self.send_to_connection(sender_id, response).await;
                return;
            }
        }

        // Check well-known names
        let names = self.inner.names.read().await;
        if let Some(&owner_id) = names.get(&name) {
            drop(names);
            let connections = self.inner.connections.read().await;
            if let Some(handle) = connections.get(&owner_id) {
                let response = MessageBuilder::method_return()
                    .serial(self.next_serial())
                    .reply_serial(serial)
                    .arg_string(&handle.unique_name)
                    .build();
                self.send_to_connection(sender_id, response).await;
                return;
            }
        }

        self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.NameHasNoOwner").await;
    }

    async fn handle_list_names(&self, sender_id: ConnectionId, serial: u32) {
        let mut all_names: Vec<String> = Vec::new();

        // Add bus name
        all_names.push("org.freedesktop.DBus".to_string());

        // Add all unique names
        {
            let connections = self.inner.connections.read().await;
            for handle in connections.values() {
                all_names.push(handle.unique_name.clone());
            }
        }

        // Add all well-known names
        {
            let names = self.inner.names.read().await;
            for name in names.keys() {
                all_names.push(name.clone());
            }
        }

        let refs: Vec<&str> = all_names.iter().map(|s| s.as_str()).collect();
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string_array(&refs)
            .build();

        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_name_has_owner(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // org.freedesktop.DBus always has an owner
        if name == "org.freedesktop.DBus" {
            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_bool(true)
                .build();
            self.send_to_connection(sender_id, response).await;
            return;
        }

        // Check unique names
        if name.starts_with(':') {
            let connections = self.inner.connections.read().await;
            let exists = connections.values().any(|c| c.unique_name == name);
            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_bool(exists)
                .build();
            self.send_to_connection(sender_id, response).await;
            return;
        }

        // Check well-known names
        let names = self.inner.names.read().await;
        let exists = names.contains_key(&name);

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_bool(exists)
            .build();

        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_introspect(&self, sender_id: ConnectionId, serial: u32) {
        let xml = r#"<!DOCTYPE node PUBLIC "-//freedesktop//DTD D-BUS Object Introspection 1.0//EN"
 "http://www.freedesktop.org/standards/dbus/1.0/introspect.dtd">
<node>
  <interface name="org.freedesktop.DBus">
    <method name="Hello">
      <arg direction="out" type="s"/>
    </method>
    <method name="RequestName">
      <arg direction="in" type="s"/>
      <arg direction="in" type="u"/>
      <arg direction="out" type="u"/>
    </method>
    <method name="ReleaseName">
      <arg direction="in" type="s"/>
      <arg direction="out" type="u"/>
    </method>
    <method name="GetNameOwner">
      <arg direction="in" type="s"/>
      <arg direction="out" type="s"/>
    </method>
    <method name="ListNames">
      <arg direction="out" type="as"/>
    </method>
    <method name="NameHasOwner">
      <arg direction="in" type="s"/>
      <arg direction="out" type="b"/>
    </method>
    <signal name="NameOwnerChanged">
      <arg type="s"/>
      <arg type="s"/>
      <arg type="s"/>
    </signal>
  </interface>
  <interface name="org.freedesktop.DBus.Introspectable">
    <method name="Introspect">
      <arg direction="out" type="s"/>
    </method>
  </interface>
</node>
"#;

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string(xml)
            .build();

        self.send_to_connection(sender_id, response).await;
    }

    async fn emit_name_owner_changed(&self, name: &str, old_owner: &str, new_owner: &str) {
        self.emit_name_owner_changed_except(name, old_owner, new_owner, 0).await;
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

        for conn_id in hello_received.iter() {
            if *conn_id != except_conn {
                if let Some(handle) = connections.get(conn_id) {
                    let _ = handle.tx.send(signal.clone()).await;
                }
            }
        }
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

    fn build_name_owner_changed_signal(&self, name: &str, old_owner: &str, new_owner: &str) -> Message {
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
