use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, info, warn};

use crate::activation::{ServiceFile, ServiceRegistry};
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
    match_rules: RwLock<HashMap<ConnectionId, Vec<MatchRule>>>,
    services: RwLock<ServiceRegistry>,
    next_connection_id: AtomicU32,
    next_serial: AtomicU32,
    bus_id: String,
}

/// A D-Bus match rule for filtering signals
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchRule {
    pub rule_string: String,
    pub message_type: Option<String>,
    pub sender: Option<String>,
    pub interface: Option<String>,
    pub member: Option<String>,
    pub path: Option<String>,
    pub destination: Option<String>,
}

impl MatchRule {
    pub fn parse(rule: &str) -> Result<Self, String> {
        let mut match_rule = MatchRule {
            rule_string: rule.to_string(),
            message_type: None,
            sender: None,
            interface: None,
            member: None,
            path: None,
            destination: None,
        };

        for part in rule.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }

            let (key, value) = part
                .split_once('=')
                .ok_or_else(|| format!("Invalid match rule part: {}", part))?;

            // Remove quotes from value
            let value = value.trim_matches('\'').trim_matches('"');

            match key {
                "type" => match_rule.message_type = Some(value.to_string()),
                "sender" => match_rule.sender = Some(value.to_string()),
                "interface" => match_rule.interface = Some(value.to_string()),
                "member" => match_rule.member = Some(value.to_string()),
                "path" => match_rule.path = Some(value.to_string()),
                "destination" => match_rule.destination = Some(value.to_string()),
                _ => {} // Ignore unknown keys (argN, path_namespace, etc.)
            }
        }

        Ok(match_rule)
    }

    pub fn matches(&self, msg: &Message) -> bool {
        // Check message type
        if let Some(ref t) = self.message_type {
            let msg_type = match msg.header.message_type {
                MessageType::Signal => "signal",
                MessageType::MethodCall => "method_call",
                MessageType::MethodReturn => "method_return",
                MessageType::Error => "error",
                _ => return false,
            };
            if t != msg_type {
                return false;
            }
        }

        // Check sender
        if let Some(ref s) = self.sender {
            if msg.sender().as_ref() != Some(s) {
                return false;
            }
        }

        // Check interface
        if let Some(ref i) = self.interface {
            if msg.interface().as_ref() != Some(i) {
                return false;
            }
        }

        // Check member
        if let Some(ref m) = self.member {
            if msg.member().as_ref() != Some(m) {
                return false;
            }
        }

        // Check path
        if let Some(ref p) = self.path {
            if msg.path().as_ref() != Some(p) {
                return false;
            }
        }

        // Check destination
        if let Some(ref d) = self.destination {
            if msg.destination().as_ref() != Some(d) {
                return false;
            }
        }

        true
    }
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

    pub async fn register_connection_with_uid(&self, tx: mpsc::Sender<Message>, uid: u32) -> ConnectionHandle {
        let id = self.inner.next_connection_id.fetch_add(1, Ordering::Relaxed);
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

        info!("Registered connection {} as {} (uid={})", id, unique_name, uid);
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
            Some("AddMatch") => self.handle_add_match(sender_id, serial, &msg).await,
            Some("RemoveMatch") => self.handle_remove_match(sender_id, serial, &msg).await,
            Some("GetId") => self.handle_get_id(sender_id, serial).await,
            Some("ListQueuedOwners") => self.handle_list_queued_owners(sender_id, serial, &msg).await,
            Some("GetConnectionUnixUser") => self.handle_get_connection_unix_user(sender_id, serial, &msg).await,
            Some("StartServiceByName") => self.handle_start_service_by_name(sender_id, serial, &msg).await,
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
                .sender("org.freedesktop.DBus")
                .destination(name)
                .arg_string(name)
                .build();

            self.send_to_connection(sender_id, response).await;

            // Send NameAcquired signal to the client (required by spec)
            let name_acquired = MessageBuilder::signal()
                .path("/org/freedesktop/DBus")
                .interface("org.freedesktop.DBus")
                .member("NameAcquired")
                .sender("org.freedesktop.DBus")
                .destination(name)
                .serial(self.next_serial())
                .arg_string(name)
                .build();

            self.send_to_connection(sender_id, name_acquired).await;

            info!("Hello from connection {}: assigned {}", sender_id, name);
        }
    }

    /// Helper to get a connection's unique name
    async fn get_unique_name(&self, conn_id: ConnectionId) -> Option<String> {
        let connections = self.inner.connections.read().await;
        connections.get(&conn_id).map(|c| c.unique_name.clone())
    }

    /// Build a method return with standard bus headers
    fn build_reply(&self, reply_serial: u32, destination: &str) -> MessageBuilder {
        MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(reply_serial)
            .sender("org.freedesktop.DBus")
            .destination(destination)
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

    async fn handle_add_match(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let rule_string = match msg.read_body_string() {
            Some(r) => r,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        let rule = match MatchRule::parse(&rule_string) {
            Ok(r) => r,
            Err(_) => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Add the rule
        let mut match_rules = self.inner.match_rules.write().await;
        match_rules.entry(sender_id).or_default().push(rule);

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .build();

        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_remove_match(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let rule_string = match msg.read_body_string() {
            Some(r) => r,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        let rule = match MatchRule::parse(&rule_string) {
            Ok(r) => r,
            Err(_) => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Remove the rule
        let mut match_rules = self.inner.match_rules.write().await;
        if let Some(rules) = match_rules.get_mut(&sender_id) {
            if let Some(pos) = rules.iter().position(|r| r.rule_string == rule.rule_string) {
                rules.remove(pos);
                let response = MessageBuilder::method_return()
                    .serial(self.next_serial())
                    .reply_serial(serial)
                    .build();
                self.send_to_connection(sender_id, response).await;
                return;
            }
        }

        self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.MatchRuleNotFound").await;
    }

    async fn handle_get_id(&self, sender_id: ConnectionId, serial: u32) {
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string(&self.inner.bus_id)
            .build();

        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_list_queued_owners(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Check if name exists
        let names = self.inner.names.read().await;
        if let Some(&owner_id) = names.get(&name) {
            drop(names);

            // Get the owner's unique name
            let connections = self.inner.connections.read().await;
            if let Some(handle) = connections.get(&owner_id) {
                let owners = [handle.unique_name.as_str()];
                let response = MessageBuilder::method_return()
                    .serial(self.next_serial())
                    .reply_serial(serial)
                    .arg_string_array(&owners)
                    .build();
                self.send_to_connection(sender_id, response).await;
                return;
            }
        }

        self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.NameHasNoOwner").await;
    }

    async fn handle_get_connection_unix_user(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        let connections = self.inner.connections.read().await;

        // Find the connection by unique name or well-known name
        let uid = if name.starts_with(':') {
            // Unique name - find directly
            connections.values().find(|c| c.unique_name == name).map(|c| c.uid)
        } else {
            // Well-known name - look up owner
            let names = self.inner.names.read().await;
            if let Some(&owner_id) = names.get(&name) {
                connections.get(&owner_id).map(|c| c.uid)
            } else {
                None
            }
        };

        if let Some(uid) = uid {
            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_uint32(uid)
                .build();
            self.send_to_connection(sender_id, response).await;
        } else {
            self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.NameHasNoOwner").await;
        }
    }

    async fn handle_start_service_by_name(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let name = match msg.read_body_string() {
            Some(n) => n,
            None => {
                self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.InvalidArgs").await;
                return;
            }
        };

        // Check if service is already running
        let names = self.inner.names.read().await;
        if names.contains_key(&name) {
            drop(names);
            // DBUS_START_REPLY_ALREADY_RUNNING = 2
            let response = MessageBuilder::method_return()
                .serial(self.next_serial())
                .reply_serial(serial)
                .arg_uint32(2)
                .build();
            self.send_to_connection(sender_id, response).await;
            return;
        }
        drop(names);

        // Check if service is activatable
        let services = self.inner.services.read().await;
        if let Some(service) = services.get_service(&name) {
            // Service is activatable - spawn it
            let exec = service.exec.clone();
            drop(services);

            info!("Activating service {} with: {}", name, exec);

            // Spawn the service
            match self.spawn_service(&exec).await {
                Ok(_) => {
                    // DBUS_START_REPLY_SUCCESS = 1
                    let response = MessageBuilder::method_return()
                        .serial(self.next_serial())
                        .reply_serial(serial)
                        .arg_uint32(1)
                        .build();
                    self.send_to_connection(sender_id, response).await;
                }
                Err(e) => {
                    warn!("Failed to activate service {}: {}", name, e);
                    self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.Spawn").await;
                }
            }
        } else {
            // Service not found
            self.send_error(sender_id, serial, "org.freedesktop.DBus.Error.ServiceUnknown").await;
        }
    }

    async fn spawn_service(&self, exec: &str) -> Result<(), String> {
        use std::process::Command;

        // Parse the exec string into command and args
        let parts: Vec<&str> = exec.split_whitespace().collect();
        if parts.is_empty() {
            return Err("Empty exec string".to_string());
        }

        let (cmd, args) = parts.split_first().unwrap();

        Command::new(cmd)
            .args(args)
            .spawn()
            .map_err(|e| format!("Failed to spawn {}: {}", cmd, e))?;

        Ok(())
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
