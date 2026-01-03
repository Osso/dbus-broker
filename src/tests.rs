#[cfg(test)]
mod hello {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn hello_returns_unique_name() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        // Send Hello method call
        let hello_msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        broker.route_message(conn.id, hello_msg).await;

        // Should receive method return with unique name
        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let body = response.read_body_string().expect("should have string body");
        assert!(body.starts_with(":1."), "unique name should start with :1.");
        assert_eq!(body, conn.unique_name);
    }

    #[tokio::test]
    async fn hello_can_only_be_called_once() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        // First Hello
        let hello1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        broker.route_message(conn.id, hello1).await;
        let _ = rx.recv().await.expect("first hello should succeed");

        // Second Hello should fail
        let hello2 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(2)
            .build();

        broker.route_message(conn.id, hello2).await;

        let response = rx.recv().await.expect("should receive error response");
        assert_eq!(response.header.message_type, MessageType::Error);

        let error_name = response.get_error_name().expect("should have error name");
        assert_eq!(error_name, "org.freedesktop.DBus.Error.Failed");
    }

    #[tokio::test]
    async fn different_connections_get_different_names() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        // Hello from conn1
        let hello1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn1.id, hello1).await;

        // Hello from conn2
        let hello2 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn2.id, hello2).await;

        let resp1 = rx1.recv().await.unwrap();
        let resp2 = rx2.recv().await.unwrap();

        let name1 = resp1.read_body_string().unwrap();
        let name2 = resp2.read_body_string().unwrap();

        assert_ne!(name1, name2, "connections should have different unique names");
    }
}

#[cfg(test)]
mod request_name {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    // RequestName flags
    const DBUS_NAME_FLAG_ALLOW_REPLACEMENT: u32 = 0x1;
    const DBUS_NAME_FLAG_REPLACE_EXISTING: u32 = 0x2;
    const DBUS_NAME_FLAG_DO_NOT_QUEUE: u32 = 0x4;

    // RequestName return values
    const DBUS_REQUEST_NAME_REPLY_PRIMARY_OWNER: u32 = 1;
    const DBUS_REQUEST_NAME_REPLY_IN_QUEUE: u32 = 2;
    const DBUS_REQUEST_NAME_REPLY_EXISTS: u32 = 3;
    const DBUS_REQUEST_NAME_REPLY_ALREADY_OWNER: u32 = 4;

    #[tokio::test]
    async fn request_name_succeeds_for_unowned_name() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        // Must call Hello first
        call_hello(&broker, conn.id, &mut rx).await;

        // Request a name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0) // flags
            .build();

        broker.route_message(conn.id, request).await;

        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let result = response.read_body_uint32().expect("should have u32 body");
        assert_eq!(result, DBUS_REQUEST_NAME_REPLY_PRIMARY_OWNER);
    }

    #[tokio::test]
    async fn request_name_fails_if_already_owned() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        call_hello(&broker, conn1.id, &mut rx1).await;
        call_hello(&broker, conn2.id, &mut rx2).await;

        // conn1 requests name
        let request1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(DBUS_NAME_FLAG_DO_NOT_QUEUE)
            .build();

        broker.route_message(conn1.id, request1).await;
        let _ = rx1.recv().await.unwrap();

        // conn2 received NameOwnerChanged signal from conn1's request - drain it
        drain_signals(&mut rx2).await;

        // conn2 tries same name with DO_NOT_QUEUE
        let request2 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(DBUS_NAME_FLAG_DO_NOT_QUEUE)
            .build();

        broker.route_message(conn2.id, request2).await;

        let response = rx2.recv().await.unwrap();
        let result = response.read_body_uint32().unwrap();
        assert_eq!(result, DBUS_REQUEST_NAME_REPLY_EXISTS);
    }

    async fn drain_signals(rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>) {
        use tokio::time::{timeout, Duration};
        while timeout(Duration::from_millis(1), rx.recv()).await.is_ok() {}
    }

    #[tokio::test]
    async fn release_name_succeeds_for_owned_name() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Request name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, request).await;
        let _ = rx.recv().await.unwrap();

        // Release name
        let release = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ReleaseName")
            .serial(3)
            .arg_string("com.example.Test")
            .build();

        broker.route_message(conn.id, release).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        // DBUS_RELEASE_NAME_REPLY_RELEASED = 1
        let result = response.read_body_uint32().unwrap();
        assert_eq!(result, 1);
    }

    #[tokio::test]
    async fn release_name_fails_for_unowned_name() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Try to release name we don't own
        let release = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ReleaseName")
            .serial(2)
            .arg_string("com.example.NotOwned")
            .build();

        broker.route_message(conn.id, release).await;

        let response = rx.recv().await.unwrap();
        // DBUS_RELEASE_NAME_REPLY_NOT_OWNER = 3
        let result = response.read_body_uint32().unwrap();
        assert_eq!(result, 3);
    }

    async fn call_hello(
        broker: &Broker,
        conn_id: crate::broker::ConnectionId,
        rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>,
    ) {
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn_id, hello).await;
        let _ = rx.recv().await.unwrap();
    }
}

#[cfg(test)]
mod name_owner_changed {
    use crate::broker::Broker;
    use crate::protocol::{HeaderField, MessageBuilder, MessageType};

    #[tokio::test]
    async fn emits_signal_on_hello() {
        let broker = Broker::new();

        // Create two connections - second one will observe signals
        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        // conn2 calls Hello first (so it can receive signals)
        let hello2 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn2.id, hello2).await;
        let _ = rx2.recv().await.unwrap(); // Hello response

        // conn1 calls Hello
        let hello1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn1.id, hello1).await;
        let _ = rx1.recv().await.unwrap(); // Hello response

        // conn2 should receive NameOwnerChanged signal for conn1's unique name
        let signal = rx2.recv().await.expect("should receive signal");
        assert_eq!(signal.header.message_type, MessageType::Signal);
        assert_eq!(signal.member(), Some("NameOwnerChanged".to_string()));
        assert_eq!(signal.interface(), Some("org.freedesktop.DBus".to_string()));

        // Body: (name, old_owner, new_owner) - for unique name, old_owner is ""
        let name = signal.read_body_string().unwrap();
        assert_eq!(name, conn1.unique_name);
    }

    #[tokio::test]
    async fn emits_signal_on_request_name() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        // Both call Hello
        call_hello(&broker, conn1.id, &mut rx1).await;
        call_hello(&broker, conn2.id, &mut rx2).await;

        // Drain any NameOwnerChanged signals from Hello
        drain_signals(&mut rx2).await;

        // conn1 requests a well-known name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn1.id, request).await;
        let _ = rx1.recv().await.unwrap(); // RequestName response

        // conn2 should receive NameOwnerChanged for com.example.Test
        let signal = rx2.recv().await.expect("should receive signal");
        assert_eq!(signal.header.message_type, MessageType::Signal);
        assert_eq!(signal.member(), Some("NameOwnerChanged".to_string()));

        let name = signal.read_body_string().unwrap();
        assert_eq!(name, "com.example.Test");
    }

    #[tokio::test]
    async fn emits_signal_on_release_name() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        call_hello(&broker, conn1.id, &mut rx1).await;
        call_hello(&broker, conn2.id, &mut rx2).await;

        // conn1 requests name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn1.id, request).await;
        let _ = rx1.recv().await.unwrap();

        // Drain signals
        drain_signals(&mut rx2).await;

        // conn1 releases name
        let release = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ReleaseName")
            .serial(3)
            .arg_string("com.example.Test")
            .build();
        broker.route_message(conn1.id, release).await;
        let _ = rx1.recv().await.unwrap();

        // conn2 should receive NameOwnerChanged with empty new_owner
        let signal = rx2.recv().await.expect("should receive signal");
        assert_eq!(signal.member(), Some("NameOwnerChanged".to_string()));

        let name = signal.read_body_string().unwrap();
        assert_eq!(name, "com.example.Test");
    }

    async fn call_hello(
        broker: &Broker,
        conn_id: crate::broker::ConnectionId,
        rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>,
    ) {
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn_id, hello).await;
        let _ = rx.recv().await.unwrap();
    }

    async fn drain_signals(rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>) {
        use tokio::time::{timeout, Duration};
        while timeout(Duration::from_millis(10), rx.recv()).await.is_ok() {}
    }
}

#[cfg(test)]
mod bus_methods {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn get_name_owner_returns_owner() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Request a name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, request).await;
        let _ = rx.recv().await.unwrap();

        // GetNameOwner
        let get_owner = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetNameOwner")
            .serial(3)
            .arg_string("com.example.Test")
            .build();
        broker.route_message(conn.id, get_owner).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let owner = response.read_body_string().unwrap();
        assert_eq!(owner, conn.unique_name);
    }

    #[tokio::test]
    async fn get_name_owner_returns_error_for_unknown() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let get_owner = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetNameOwner")
            .serial(2)
            .arg_string("com.example.DoesNotExist")
            .build();
        broker.route_message(conn.id, get_owner).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::Error);
        assert_eq!(
            response.get_error_name(),
            Some("org.freedesktop.DBus.Error.NameHasNoOwner".to_string())
        );
    }

    #[tokio::test]
    async fn list_names_includes_unique_and_well_known() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Request a well-known name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, request).await;
        let _ = rx.recv().await.unwrap();

        // ListNames
        let list = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ListNames")
            .serial(3)
            .build();
        broker.route_message(conn.id, list).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let names = response.read_body_string_array().unwrap();
        assert!(names.contains(&"org.freedesktop.DBus".to_string()));
        assert!(names.contains(&conn.unique_name));
        assert!(names.contains(&"com.example.Test".to_string()));
    }

    #[tokio::test]
    async fn name_has_owner_returns_true_for_owned() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Request a name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, request).await;
        let _ = rx.recv().await.unwrap();

        // NameHasOwner
        let has_owner = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("NameHasOwner")
            .serial(3)
            .arg_string("com.example.Test")
            .build();
        broker.route_message(conn.id, has_owner).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let result = response.read_body_bool().unwrap();
        assert!(result);
    }

    #[tokio::test]
    async fn name_has_owner_returns_false_for_unowned() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let has_owner = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("NameHasOwner")
            .serial(2)
            .arg_string("com.example.DoesNotExist")
            .build();
        broker.route_message(conn.id, has_owner).await;

        let response = rx.recv().await.unwrap();
        let result = response.read_body_bool().unwrap();
        assert!(!result);
    }

    async fn call_hello(
        broker: &Broker,
        conn_id: crate::broker::ConnectionId,
        rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>,
    ) {
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn_id, hello).await;
        let _ = rx.recv().await.unwrap();
    }
}

#[cfg(test)]
mod introspect {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn introspect_returns_xml() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let introspect = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus.Introspectable")
            .member("Introspect")
            .serial(2)
            .build();
        broker.route_message(conn.id, introspect).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let xml = response.read_body_string().unwrap();
        assert!(xml.starts_with("<!DOCTYPE"));
        assert!(xml.contains("<interface name=\"org.freedesktop.DBus\">"));
        assert!(xml.contains("<method name=\"Hello\">"));
        assert!(xml.contains("<method name=\"RequestName\">"));
        assert!(xml.contains("<signal name=\"NameOwnerChanged\">"));
    }

    async fn call_hello(
        broker: &Broker,
        conn_id: crate::broker::ConnectionId,
        rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>,
    ) {
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn_id, hello).await;
        let _ = rx.recv().await.unwrap();
    }
}

#[cfg(test)]
mod header_fields {
    use crate::protocol::{HeaderField, MessageBuilder};

    #[test]
    fn parse_destination_from_header() {
        let msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        assert_eq!(
            msg.get_header_field(HeaderField::Destination),
            Some("org.freedesktop.DBus".to_string())
        );
    }

    #[test]
    fn parse_path_from_header() {
        let msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        assert_eq!(
            msg.get_header_field(HeaderField::Path),
            Some("/org/freedesktop/DBus".to_string())
        );
    }

    #[test]
    fn parse_interface_from_header() {
        let msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        assert_eq!(
            msg.get_header_field(HeaderField::Interface),
            Some("org.freedesktop.DBus".to_string())
        );
    }

    #[test]
    fn parse_member_from_header() {
        let msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        assert_eq!(
            msg.get_header_field(HeaderField::Member),
            Some("Hello".to_string())
        );
    }

    #[test]
    fn parse_sender_from_header() {
        let msg = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .sender(":1.42")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();

        assert_eq!(
            msg.get_header_field(HeaderField::Sender),
            Some(":1.42".to_string())
        );
    }
}
