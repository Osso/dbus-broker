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
    use tokio::time::{Duration, timeout};
    let result = timeout(Duration::from_millis(10), rx1.recv()).await;
    assert!(
        result.is_err(),
        "should not receive signal for non-matching sender"
    );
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
    use tokio::time::{Duration, timeout};
    let result = timeout(Duration::from_millis(10), rx1.recv()).await;
    assert!(
        result.is_err(),
        "should not receive signal after RemoveMatch"
    );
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
    use tokio::time::{Duration, timeout};
    while timeout(Duration::from_millis(10), rx.recv()).await.is_ok() {}
}
