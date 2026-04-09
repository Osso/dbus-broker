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
