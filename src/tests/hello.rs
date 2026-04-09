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

    let body = response
        .read_body_string()
        .expect("should have string body");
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

    assert_ne!(
        name1, name2,
        "connections should have different unique names"
    );
}
