use crate::activation::{ServiceFile, ServiceRegistry};
use std::path::PathBuf;

#[test]
fn parse_simple_service_file() {
    let content = r#"[D-BUS Service]
Name=org.example.Test
Exec=/usr/bin/test-service
"#;
    let service = ServiceFile::parse(content).expect("should parse");
    assert_eq!(service.name, "org.example.Test");
    assert_eq!(service.exec, "/usr/bin/test-service");
}

#[test]
fn parse_service_file_with_args() {
    let content = r#"[D-BUS Service]
Name=org.freedesktop.secrets
Exec=/usr/bin/gnome-keyring-daemon --start --foreground --components=secrets
"#;
    let service = ServiceFile::parse(content).expect("should parse");
    assert_eq!(service.name, "org.freedesktop.secrets");
    assert_eq!(
        service.exec,
        "/usr/bin/gnome-keyring-daemon --start --foreground --components=secrets"
    );
}

#[test]
fn parse_service_file_ignores_comments() {
    let content = r#"# This is a comment
[D-BUS Service]
Name=org.example.Test
# Another comment
Exec=/usr/bin/test
"#;
    let service = ServiceFile::parse(content).expect("should parse");
    assert_eq!(service.name, "org.example.Test");
    assert_eq!(service.exec, "/usr/bin/test");
}

#[test]
fn parse_service_file_missing_name_fails() {
    let content = r#"[D-BUS Service]
Exec=/usr/bin/test
"#;
    let result = ServiceFile::parse(content);
    assert!(result.is_err());
}

#[test]
fn parse_service_file_missing_exec_fails() {
    let content = r#"[D-BUS Service]
Name=org.example.Test
"#;
    let result = ServiceFile::parse(content);
    assert!(result.is_err());
}

#[test]
fn registry_finds_service_by_name() {
    let mut registry = ServiceRegistry::new();
    registry.add_service(ServiceFile {
        name: "org.example.Test".to_string(),
        exec: "/usr/bin/test".to_string(),
        path: PathBuf::from("/test.service"),
    });

    let service = registry.get_service("org.example.Test");
    assert!(service.is_some());
    assert_eq!(service.unwrap().exec, "/usr/bin/test");
}

#[test]
fn registry_returns_none_for_unknown_service() {
    let registry = ServiceRegistry::new();
    assert!(registry.get_service("org.example.Unknown").is_none());
}

// Integration test: broker knows about activatable services
#[tokio::test]
async fn broker_can_check_activatable_service() {
    use crate::broker::Broker;

    let broker = Broker::new();

    // Register a mock service
    broker
        .register_activatable_service(ServiceFile {
            name: "org.example.Activatable".to_string(),
            exec: "/usr/bin/test-service".to_string(),
            path: PathBuf::from("/test.service"),
        })
        .await;

    assert!(broker.is_activatable("org.example.Activatable").await);
    assert!(!broker.is_activatable("org.example.NotActivatable").await);
}

// Test StartServiceByName method
#[tokio::test]
async fn start_service_by_name_returns_already_running() {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    let broker = Broker::new();
    let (conn, mut rx) = broker.create_test_connection().await;

    // Hello first
    let hello = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();
    broker.route_message(conn.id, hello).await;
    let _ = rx.recv().await.unwrap(); // MethodReturn
    let _ = rx.recv().await.unwrap(); // NameAcquired signal

    // Request a name
    let request = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("RequestName")
        .serial(2)
        .arg_string("org.example.Running")
        .arg_uint32(0)
        .build();
    broker.route_message(conn.id, request).await;
    let _ = rx.recv().await.unwrap();

    // StartServiceByName for already running service
    let start = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("StartServiceByName")
        .serial(3)
        .arg_string("org.example.Running")
        .arg_uint32(0) // flags
        .build();
    broker.route_message(conn.id, start).await;

    let response = rx.recv().await.unwrap();
    assert_eq!(response.header.message_type, MessageType::MethodReturn);

    // Should return DBUS_START_REPLY_ALREADY_RUNNING (2)
    let result = response.read_body_uint32().unwrap();
    assert_eq!(result, 2); // ALREADY_RUNNING
}

#[tokio::test]
async fn start_service_by_name_fails_for_unknown() {
    use crate::broker::Broker;
    use crate::protocol::{MessageBuilder, MessageType};

    let broker = Broker::new();
    let (conn, mut rx) = broker.create_test_connection().await;

    // Hello first
    let hello = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();
    broker.route_message(conn.id, hello).await;
    let _ = rx.recv().await.unwrap(); // MethodReturn
    let _ = rx.recv().await.unwrap(); // NameAcquired signal

    // StartServiceByName for unknown service (not running, not activatable)
    let start = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("StartServiceByName")
        .serial(2)
        .arg_string("org.example.Unknown")
        .arg_uint32(0)
        .build();
    broker.route_message(conn.id, start).await;

    let response = rx.recv().await.unwrap();
    assert_eq!(response.header.message_type, MessageType::Error);
    assert_eq!(
        response.get_error_name(),
        Some("org.freedesktop.DBus.Error.ServiceUnknown".to_string())
    );
}
