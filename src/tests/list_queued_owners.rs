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

    let owners = response
        .read_body_string_array()
        .expect("should have string array");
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
