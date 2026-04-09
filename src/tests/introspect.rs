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
