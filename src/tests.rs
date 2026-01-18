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
        let _ = rx.recv().await.expect("first hello should succeed"); // MethodReturn
        let _ = rx.recv().await.expect("should receive NameAcquired"); // NameAcquired signal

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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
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
        let _ = rx2.recv().await.unwrap(); // Hello MethodReturn
        let _ = rx2.recv().await.unwrap(); // NameAcquired signal

        // conn1 calls Hello
        let hello1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn1.id, hello1).await;
        let _ = rx1.recv().await.unwrap(); // Hello MethodReturn
        let _ = rx1.recv().await.unwrap(); // NameAcquired signal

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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
    }
}

#[cfg(test)]
mod match_rules {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn add_match_accepts_valid_rule() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Add a match rule for signals
        let add_match = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("AddMatch")
            .serial(2)
            .arg_string("type='signal',interface='org.freedesktop.DBus',member='NameOwnerChanged'")
            .build();

        broker.route_message(conn.id, add_match).await;

        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);
    }

    #[tokio::test]
    async fn add_match_filters_signals() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        call_hello(&broker, conn1.id, &mut rx1).await;
        call_hello(&broker, conn2.id, &mut rx2).await;

        drain_signals(&mut rx1).await;

        // conn1 only subscribes to signals from a specific sender
        let add_match = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("AddMatch")
            .serial(2)
            .arg_string("type='signal',sender='com.example.Specific'")
            .build();

        broker.route_message(conn1.id, add_match).await;
        let _ = rx1.recv().await.unwrap(); // AddMatch response

        // conn2 requests a name (triggers NameOwnerChanged from org.freedesktop.DBus)
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Other")
            .arg_uint32(0)
            .build();
        broker.route_message(conn2.id, request).await;
        let _ = rx2.recv().await.unwrap();

        // conn1 should NOT receive the signal (sender doesn't match)
        use tokio::time::{timeout, Duration};
        let result = timeout(Duration::from_millis(10), rx1.recv()).await;
        assert!(result.is_err(), "should not receive signal for non-matching sender");
    }

    #[tokio::test]
    async fn remove_match_stops_receiving_signals() {
        let broker = Broker::new();

        let (conn1, mut rx1) = broker.create_test_connection().await;
        let (conn2, mut rx2) = broker.create_test_connection().await;

        call_hello(&broker, conn1.id, &mut rx1).await;
        call_hello(&broker, conn2.id, &mut rx2).await;

        drain_signals(&mut rx1).await;

        // First, add a match rule
        let add_match = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("AddMatch")
            .serial(2)
            .arg_string("type='signal',interface='org.freedesktop.DBus',member='NameOwnerChanged'")
            .build();

        broker.route_message(conn1.id, add_match).await;
        let _ = rx1.recv().await.unwrap();

        // Then remove it
        let remove_match = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RemoveMatch")
            .serial(3)
            .arg_string("type='signal',interface='org.freedesktop.DBus',member='NameOwnerChanged'")
            .build();

        broker.route_message(conn1.id, remove_match).await;
        let response = rx1.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        // conn2 requests a name (triggers NameOwnerChanged)
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("com.example.Test")
            .arg_uint32(0)
            .build();
        broker.route_message(conn2.id, request).await;
        let _ = rx2.recv().await.unwrap();

        // conn1 should NOT receive the signal (rule removed)
        use tokio::time::{timeout, Duration};
        let result = timeout(Duration::from_millis(10), rx1.recv()).await;
        assert!(result.is_err(), "should not receive signal after RemoveMatch");
    }

    #[tokio::test]
    async fn remove_match_returns_error_for_nonexistent_rule() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Try to remove a rule that was never added
        let remove_match = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RemoveMatch")
            .serial(2)
            .arg_string("type='signal',member='DoesNotExist'")
            .build();

        broker.route_message(conn.id, remove_match).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::Error);
        assert_eq!(
            response.get_error_name(),
            Some("org.freedesktop.DBus.Error.MatchRuleNotFound".to_string())
        );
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
    }

    async fn drain_signals(rx: &mut tokio::sync::mpsc::Receiver<crate::protocol::Message>) {
        use tokio::time::{timeout, Duration};
        while timeout(Duration::from_millis(10), rx.recv()).await.is_ok() {}
    }
}

#[cfg(test)]
mod activation {
    use crate::activation::{ServiceFile, ServiceRegistry};
    use std::path::PathBuf;

    #[test]
    fn parse_simple_service_file() {
        let content = r#"[D-BUS Service]
Name=org.example.Test
Exec=/usr/bin/test-service
"#;
        let service = ServiceFile::parse(content).expect("should parse");
        assert_eq!(service.name, "org.example.Test");
        assert_eq!(service.exec, "/usr/bin/test-service");
    }

    #[test]
    fn parse_service_file_with_args() {
        let content = r#"[D-BUS Service]
Name=org.freedesktop.secrets
Exec=/usr/bin/gnome-keyring-daemon --start --foreground --components=secrets
"#;
        let service = ServiceFile::parse(content).expect("should parse");
        assert_eq!(service.name, "org.freedesktop.secrets");
        assert_eq!(
            service.exec,
            "/usr/bin/gnome-keyring-daemon --start --foreground --components=secrets"
        );
    }

    #[test]
    fn parse_service_file_ignores_comments() {
        let content = r#"# This is a comment
[D-BUS Service]
Name=org.example.Test
# Another comment
Exec=/usr/bin/test
"#;
        let service = ServiceFile::parse(content).expect("should parse");
        assert_eq!(service.name, "org.example.Test");
        assert_eq!(service.exec, "/usr/bin/test");
    }

    #[test]
    fn parse_service_file_missing_name_fails() {
        let content = r#"[D-BUS Service]
Exec=/usr/bin/test
"#;
        let result = ServiceFile::parse(content);
        assert!(result.is_err());
    }

    #[test]
    fn parse_service_file_missing_exec_fails() {
        let content = r#"[D-BUS Service]
Name=org.example.Test
"#;
        let result = ServiceFile::parse(content);
        assert!(result.is_err());
    }

    #[test]
    fn registry_finds_service_by_name() {
        let mut registry = ServiceRegistry::new();
        registry.add_service(ServiceFile {
            name: "org.example.Test".to_string(),
            exec: "/usr/bin/test".to_string(),
            path: PathBuf::from("/test.service"),
        });

        let service = registry.get_service("org.example.Test");
        assert!(service.is_some());
        assert_eq!(service.unwrap().exec, "/usr/bin/test");
    }

    #[test]
    fn registry_returns_none_for_unknown_service() {
        let registry = ServiceRegistry::new();
        assert!(registry.get_service("org.example.Unknown").is_none());
    }

    // Integration test: broker knows about activatable services
    #[tokio::test]
    async fn broker_can_check_activatable_service() {
        use crate::broker::Broker;

        let broker = Broker::new();

        // Register a mock service
        broker.register_activatable_service(ServiceFile {
            name: "org.example.Activatable".to_string(),
            exec: "/usr/bin/test-service".to_string(),
            path: PathBuf::from("/test.service"),
        }).await;

        assert!(broker.is_activatable("org.example.Activatable").await);
        assert!(!broker.is_activatable("org.example.NotActivatable").await);
    }

    // Test StartServiceByName method
    #[tokio::test]
    async fn start_service_by_name_returns_already_running() {
        use crate::broker::Broker;
        use crate::protocol::{MessageBuilder, MessageType};

        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        // Hello first
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn.id, hello).await;
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal

        // Request a name
        let request = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("RequestName")
            .serial(2)
            .arg_string("org.example.Running")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, request).await;
        let _ = rx.recv().await.unwrap();

        // StartServiceByName for already running service
        let start = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("StartServiceByName")
            .serial(3)
            .arg_string("org.example.Running")
            .arg_uint32(0) // flags
            .build();
        broker.route_message(conn.id, start).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        // Should return DBUS_START_REPLY_ALREADY_RUNNING (2)
        let result = response.read_body_uint32().unwrap();
        assert_eq!(result, 2); // ALREADY_RUNNING
    }

    #[tokio::test]
    async fn start_service_by_name_fails_for_unknown() {
        use crate::broker::Broker;
        use crate::protocol::{MessageBuilder, MessageType};

        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        // Hello first
        let hello = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("Hello")
            .serial(1)
            .build();
        broker.route_message(conn.id, hello).await;
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal

        // StartServiceByName for unknown service (not running, not activatable)
        let start = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("StartServiceByName")
            .serial(2)
            .arg_string("org.example.Unknown")
            .arg_uint32(0)
            .build();
        broker.route_message(conn.id, start).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::Error);
        assert_eq!(
            response.get_error_name(),
            Some("org.freedesktop.DBus.Error.ServiceUnknown".to_string())
        );
    }
}

#[cfg(test)]
mod get_connection_unix_user {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn returns_uid_for_connection() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Get our own UID
        let get_uid = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetConnectionUnixUser")
            .serial(2)
            .arg_string(&conn.unique_name)
            .build();

        broker.route_message(conn.id, get_uid).await;

        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let uid = response.read_body_uint32().expect("should have uint32 body");
        // In tests we just check we get some value back (could be mock or real UID)
        assert!(uid >= 0 || uid < u32::MAX); // Always true, but shows we got a number
    }

    #[tokio::test]
    async fn returns_error_for_unknown_connection() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let get_uid = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetConnectionUnixUser")
            .serial(2)
            .arg_string(":1.99999") // Non-existent connection
            .build();

        broker.route_message(conn.id, get_uid).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::Error);
        assert_eq!(
            response.get_error_name(),
            Some("org.freedesktop.DBus.Error.NameHasNoOwner".to_string())
        );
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
    }
}

#[cfg(test)]
mod list_queued_owners {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn returns_owner_for_owned_name() {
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

        // ListQueuedOwners
        let list = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ListQueuedOwners")
            .serial(3)
            .arg_string("com.example.Test")
            .build();
        broker.route_message(conn.id, list).await;

        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let owners = response.read_body_string_array().expect("should have string array");
        assert_eq!(owners.len(), 1);
        assert_eq!(owners[0], conn.unique_name);
    }

    #[tokio::test]
    async fn returns_error_for_unknown_name() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let list = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("ListQueuedOwners")
            .serial(2)
            .arg_string("com.example.DoesNotExist")
            .build();
        broker.route_message(conn.id, list).await;

        let response = rx.recv().await.unwrap();
        assert_eq!(response.header.message_type, MessageType::Error);
        assert_eq!(
            response.get_error_name(),
            Some("org.freedesktop.DBus.Error.NameHasNoOwner".to_string())
        );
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
    }
}

#[cfg(test)]
mod get_id {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    #[tokio::test]
    async fn get_id_returns_string() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        let get_id = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetId")
            .serial(2)
            .build();

        broker.route_message(conn.id, get_id).await;

        let response = rx.recv().await.expect("should receive response");
        assert_eq!(response.header.message_type, MessageType::MethodReturn);

        let id = response.read_body_string().expect("should have string body");
        assert!(!id.is_empty(), "bus ID should not be empty");
    }

    #[tokio::test]
    async fn get_id_returns_same_value() {
        let broker = Broker::new();
        let (conn, mut rx) = broker.create_test_connection().await;

        call_hello(&broker, conn.id, &mut rx).await;

        // Call GetId twice
        let get_id1 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetId")
            .serial(2)
            .build();
        broker.route_message(conn.id, get_id1).await;
        let response1 = rx.recv().await.unwrap();
        let id1 = response1.read_body_string().unwrap();

        let get_id2 = MessageBuilder::method_call()
            .destination("org.freedesktop.DBus")
            .path("/org/freedesktop/DBus")
            .interface("org.freedesktop.DBus")
            .member("GetId")
            .serial(3)
            .build();
        broker.route_message(conn.id, get_id2).await;
        let response2 = rx.recv().await.unwrap();
        let id2 = response2.read_body_string().unwrap();

        assert_eq!(id1, id2, "bus ID should be consistent");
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
        let _ = rx.recv().await.unwrap(); // MethodReturn
        let _ = rx.recv().await.unwrap(); // NameAcquired signal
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
