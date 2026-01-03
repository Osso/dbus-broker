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
mod header_fields {
    use crate::protocol::{HeaderField, Message, MessageBuilder};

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
