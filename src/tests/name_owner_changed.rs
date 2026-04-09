use crate::broker::Broker;
use crate::protocol::{MessageBuilder, MessageType};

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
    use tokio::time::{Duration, timeout};
    while timeout(Duration::from_millis(10), rx.recv()).await.is_ok() {}
}
