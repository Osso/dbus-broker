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

    let id = response
        .read_body_string()
        .expect("should have string body");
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
