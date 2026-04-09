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
