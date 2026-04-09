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

    let uid = response
        .read_body_uint32()
        .expect("should have uint32 body");
    let expected_uid = unsafe { libc::getuid() };
    assert_eq!(uid, expected_uid);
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
