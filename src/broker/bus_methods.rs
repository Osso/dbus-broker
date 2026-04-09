use tracing::{debug, info, warn};

use crate::protocol::{Message, MessageBuilder};

use super::{Broker, ConnectionId, MatchRule, NameRequestResult};

const BUS_NAME: &str = "org.freedesktop.DBus";
const INTROSPECTABLE_INTERFACE: &str = "org.freedesktop.DBus.Introspectable";
const INVALID_ARGS_ERROR: &str = "org.freedesktop.DBus.Error.InvalidArgs";
const UNKNOWN_METHOD_ERROR: &str = "org.freedesktop.DBus.Error.UnknownMethod";
const FAILED_ERROR: &str = "org.freedesktop.DBus.Error.Failed";
const NAME_HAS_NO_OWNER_ERROR: &str = "org.freedesktop.DBus.Error.NameHasNoOwner";
const MATCH_RULE_NOT_FOUND_ERROR: &str = "org.freedesktop.DBus.Error.MatchRuleNotFound";
const SPAWN_ERROR: &str = "org.freedesktop.DBus.Error.Spawn";
const SERVICE_UNKNOWN_ERROR: &str = "org.freedesktop.DBus.Error.ServiceUnknown";
const START_REPLY_SUCCESS: u32 = 1;
const START_REPLY_ALREADY_RUNNING: u32 = 2;

const INTROSPECTION_XML: &str = r#"<!DOCTYPE node PUBLIC "-//freedesktop//DTD D-BUS Object Introspection 1.0//EN"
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

impl Broker {
    pub(super) async fn handle_bus_message(&self, sender_id: ConnectionId, msg: Message) {
        let interface = msg.interface();
        let member = msg.member();
        let serial = msg.header.serial;

        debug!(
            "Bus message from {}: interface={:?} member={:?}",
            sender_id, interface, member
        );

        if is_introspect_request(interface.as_deref(), member.as_deref()) {
            self.handle_introspect(sender_id, serial).await;
            return;
        }

        let Some(member) = member.as_deref() else {
            self.send_error(sender_id, serial, FAILED_ERROR).await;
            return;
        };

        self.dispatch_bus_member(sender_id, serial, member, &msg)
            .await;
    }

    async fn dispatch_bus_member(
        &self,
        sender_id: ConnectionId,
        serial: u32,
        member: &str,
        msg: &Message,
    ) {
        match member {
            "Hello" => self.handle_hello(sender_id, serial).await,
            "RequestName" => self.handle_request_name(sender_id, serial, msg).await,
            "ReleaseName" => self.handle_release_name(sender_id, serial, msg).await,
            "GetNameOwner" => self.handle_get_name_owner(sender_id, serial, msg).await,
            "ListNames" => self.handle_list_names(sender_id, serial).await,
            "NameHasOwner" => self.handle_name_has_owner(sender_id, serial, msg).await,
            "AddMatch" => self.handle_add_match(sender_id, serial, msg).await,
            "RemoveMatch" => self.handle_remove_match(sender_id, serial, msg).await,
            "GetId" => self.handle_get_id(sender_id, serial).await,
            "ListQueuedOwners" => self.handle_list_queued_owners(sender_id, serial, msg).await,
            "GetConnectionUnixUser" => {
                self.handle_get_connection_unix_user(sender_id, serial, msg)
                    .await;
            }
            "StartServiceByName" => {
                self.handle_start_service_by_name(sender_id, serial, msg)
                    .await;
            }
            other => {
                warn!("Unknown bus method: {}", other);
                self.send_error(sender_id, serial, UNKNOWN_METHOD_ERROR)
                    .await;
            }
        }
    }

    async fn handle_hello(&self, sender_id: ConnectionId, serial: u32) {
        if self.hello_already_received(sender_id).await {
            self.send_error(sender_id, serial, FAILED_ERROR).await;
            return;
        }

        let Some(name) = self.get_unique_name(sender_id).await else {
            return;
        };

        self.emit_name_owner_changed(&name, "", &name).await;
        self.mark_hello_received(sender_id).await;
        self.send_hello_response(sender_id, serial, &name).await;
        self.send_name_acquired_signal(sender_id, &name).await;
        info!("Hello from connection {}: assigned {}", sender_id, name);
    }

    async fn hello_already_received(&self, sender_id: ConnectionId) -> bool {
        self.inner.hello_received.read().await.contains(&sender_id)
    }

    async fn mark_hello_received(&self, sender_id: ConnectionId) {
        self.inner.hello_received.write().await.insert(sender_id);
    }

    async fn send_hello_response(&self, sender_id: ConnectionId, serial: u32, name: &str) {
        let response = self.build_reply(serial, name).arg_string(name).build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn send_name_acquired_signal(&self, sender_id: ConnectionId, name: &str) {
        let signal = MessageBuilder::signal()
            .path("/org/freedesktop/DBus")
            .interface(BUS_NAME)
            .member("NameAcquired")
            .sender(BUS_NAME)
            .destination(name)
            .serial(self.next_serial())
            .arg_string(name)
            .build();
        self.send_to_connection(sender_id, signal).await;
    }

    async fn get_unique_name(&self, conn_id: ConnectionId) -> Option<String> {
        let connections = self.inner.connections.read().await;
        connections.get(&conn_id).map(|c| c.unique_name.clone())
    }

    fn build_reply(&self, reply_serial: u32, destination: &str) -> MessageBuilder {
        MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(reply_serial)
            .sender(BUS_NAME)
            .destination(destination)
    }

    async fn handle_request_name(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        let flags = msg.read_body_uint32_at_offset(name.len() + 5);
        let do_not_queue = flags.is_some_and(|flag| flag & 0x4 != 0);
        let sender_unique_name = self.get_unique_name(sender_id).await;
        let result = self.request_name(sender_id, &name).await;
        let code = request_name_code(result, do_not_queue);

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(code)
            .build();
        self.send_to_connection(sender_id, response).await;

        if code == NameRequestResult::PrimaryOwner as u32 {
            if let Some(owner) = sender_unique_name {
                self.emit_name_owner_changed_except(&name, "", &owner, sender_id)
                    .await;
            }
        }
    }

    async fn handle_release_name(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        let sender_unique_name = self.get_unique_name(sender_id).await;
        let released = self.release_name(sender_id, &name).await;
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(release_name_code(released))
            .build();
        self.send_to_connection(sender_id, response).await;

        if released {
            if let Some(old_owner) = sender_unique_name {
                self.emit_name_owner_changed_except(&name, &old_owner, "", sender_id)
                    .await;
            }
        }
    }

    async fn handle_get_name_owner(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        if name == BUS_NAME {
            self.reply_with_string(sender_id, serial, BUS_NAME).await;
            return;
        }

        if self.unique_name_exists(&name).await {
            self.reply_with_string(sender_id, serial, &name).await;
            return;
        }

        if let Some(owner) = self.well_known_name_owner(&name).await {
            self.reply_with_string(sender_id, serial, &owner).await;
            return;
        }

        self.send_error(sender_id, serial, NAME_HAS_NO_OWNER_ERROR)
            .await;
    }

    async fn handle_list_names(&self, sender_id: ConnectionId, serial: u32) {
        let names = self.bus_names().await;
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string_array(&refs)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn bus_names(&self) -> Vec<String> {
        let mut all_names = vec![BUS_NAME.to_string()];

        let connections = self.inner.connections.read().await;
        for handle in connections.values() {
            all_names.push(handle.unique_name.clone());
        }
        drop(connections);

        let names = self.inner.names.read().await;
        for name in names.keys() {
            all_names.push(name.clone());
        }

        all_names
    }

    async fn handle_name_has_owner(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        let has_owner = self.name_has_owner(&name).await;
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_bool(has_owner)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn name_has_owner(&self, name: &str) -> bool {
        if name == BUS_NAME {
            return true;
        }

        if self.unique_name_exists(name).await {
            return true;
        }

        self.inner.names.read().await.contains_key(name)
    }

    async fn handle_add_match(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(rule) = self.message_match_rule(sender_id, serial, msg).await else {
            return;
        };

        self.inner
            .match_rules
            .write()
            .await
            .entry(sender_id)
            .or_default()
            .push(rule);

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_remove_match(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(rule) = self.message_match_rule(sender_id, serial, msg).await else {
            return;
        };

        let mut match_rules = self.inner.match_rules.write().await;
        let Some(rules) = match_rules.get_mut(&sender_id) else {
            self.send_error(sender_id, serial, MATCH_RULE_NOT_FOUND_ERROR)
                .await;
            return;
        };

        let Some(position) = rules
            .iter()
            .position(|existing| existing.rule_string == rule.rule_string)
        else {
            self.send_error(sender_id, serial, MATCH_RULE_NOT_FOUND_ERROR)
                .await;
            return;
        };

        rules.remove(position);
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_get_id(&self, sender_id: ConnectionId, serial: u32) {
        self.reply_with_string(sender_id, serial, &self.inner.bus_id)
            .await;
    }

    async fn handle_list_queued_owners(&self, sender_id: ConnectionId, serial: u32, msg: &Message) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        let Some(owner) = self.well_known_name_owner(&name).await else {
            self.send_error(sender_id, serial, NAME_HAS_NO_OWNER_ERROR)
                .await;
            return;
        };

        let owners = [owner.as_str()];
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string_array(&owners)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_get_connection_unix_user(
        &self,
        sender_id: ConnectionId,
        serial: u32,
        msg: &Message,
    ) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        let Some(uid) = self.connection_uid_for_name(&name).await else {
            self.send_error(sender_id, serial, NAME_HAS_NO_OWNER_ERROR)
                .await;
            return;
        };

        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(uid)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn handle_start_service_by_name(
        &self,
        sender_id: ConnectionId,
        serial: u32,
        msg: &Message,
    ) {
        let Some(name) = self.message_name_arg(sender_id, serial, msg).await else {
            return;
        };

        if self.inner.names.read().await.contains_key(&name) {
            self.reply_with_u32(sender_id, serial, START_REPLY_ALREADY_RUNNING)
                .await;
            return;
        }

        let Some(exec) = self.activatable_service_exec(&name).await else {
            self.send_error(sender_id, serial, SERVICE_UNKNOWN_ERROR)
                .await;
            return;
        };

        info!("Activating service {} with: {}", name, exec);
        if let Err(error) = self.spawn_service(&exec).await {
            warn!("Failed to activate service {}: {}", name, error);
            self.send_error(sender_id, serial, SPAWN_ERROR).await;
            return;
        }

        self.reply_with_u32(sender_id, serial, START_REPLY_SUCCESS)
            .await;
    }

    async fn spawn_service(&self, exec: &str) -> Result<(), String> {
        use std::process::Command;

        let parts: Vec<&str> = exec.split_whitespace().collect();
        let Some((cmd, args)) = parts.split_first() else {
            return Err("Empty exec string".to_string());
        };

        Command::new(cmd)
            .args(args)
            .spawn()
            .map_err(|error| format!("Failed to spawn {}: {}", cmd, error))?;
        Ok(())
    }

    async fn handle_introspect(&self, sender_id: ConnectionId, serial: u32) {
        self.reply_with_string(sender_id, serial, INTROSPECTION_XML)
            .await;
    }

    async fn message_name_arg(
        &self,
        sender_id: ConnectionId,
        serial: u32,
        msg: &Message,
    ) -> Option<String> {
        match msg.read_body_string() {
            Some(name) => Some(name),
            None => {
                self.send_error(sender_id, serial, INVALID_ARGS_ERROR).await;
                None
            }
        }
    }

    async fn message_match_rule(
        &self,
        sender_id: ConnectionId,
        serial: u32,
        msg: &Message,
    ) -> Option<MatchRule> {
        let rule_string = self.message_name_arg(sender_id, serial, msg).await?;

        match MatchRule::parse(&rule_string) {
            Ok(rule) => Some(rule),
            Err(_) => {
                self.send_error(sender_id, serial, INVALID_ARGS_ERROR).await;
                None
            }
        }
    }

    async fn unique_name_exists(&self, name: &str) -> bool {
        if !name.starts_with(':') {
            return false;
        }

        self.inner
            .connections
            .read()
            .await
            .values()
            .any(|connection| connection.unique_name == name)
    }

    async fn well_known_name_owner(&self, name: &str) -> Option<String> {
        let owner_id = self.inner.names.read().await.get(name).copied()?;
        let connections = self.inner.connections.read().await;
        connections
            .get(&owner_id)
            .map(|handle| handle.unique_name.clone())
    }

    async fn connection_uid_for_name(&self, name: &str) -> Option<u32> {
        if name.starts_with(':') {
            let connections = self.inner.connections.read().await;
            return connections
                .values()
                .find(|connection| connection.unique_name == name)
                .map(|connection| connection.uid);
        }

        let owner_id = self.inner.names.read().await.get(name).copied()?;
        let connections = self.inner.connections.read().await;
        connections.get(&owner_id).map(|connection| connection.uid)
    }

    async fn activatable_service_exec(&self, name: &str) -> Option<String> {
        let services = self.inner.services.read().await;
        services
            .get_service(name)
            .map(|service| service.exec.clone())
    }

    async fn reply_with_string(&self, sender_id: ConnectionId, serial: u32, value: &str) {
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_string(value)
            .build();
        self.send_to_connection(sender_id, response).await;
    }

    async fn reply_with_u32(&self, sender_id: ConnectionId, serial: u32, value: u32) {
        let response = MessageBuilder::method_return()
            .serial(self.next_serial())
            .reply_serial(serial)
            .arg_uint32(value)
            .build();
        self.send_to_connection(sender_id, response).await;
    }
}

fn is_introspect_request(interface: Option<&str>, member: Option<&str>) -> bool {
    interface == Some(INTROSPECTABLE_INTERFACE) && member == Some("Introspect")
}

fn request_name_code(result: NameRequestResult, do_not_queue: bool) -> u32 {
    match result {
        NameRequestResult::PrimaryOwner => NameRequestResult::PrimaryOwner as u32,
        NameRequestResult::InQueue if do_not_queue => NameRequestResult::NameExists as u32,
        NameRequestResult::InQueue => NameRequestResult::InQueue as u32,
        NameRequestResult::NameExists => NameRequestResult::NameExists as u32,
        NameRequestResult::AlreadyOwner => NameRequestResult::AlreadyOwner as u32,
    }
}

fn release_name_code(released: bool) -> u32 {
    if released { 1 } else { 3 }
}
