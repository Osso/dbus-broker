use crate::protocol::{HeaderField, MessageBuilder};

#[test]
fn parse_destination_from_header() {
    let msg = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();

    assert_eq!(
        msg.get_header_field(HeaderField::Destination),
        Some("org.freedesktop.DBus".to_string())
    );
}

#[test]
fn parse_path_from_header() {
    let msg = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();

    assert_eq!(
        msg.get_header_field(HeaderField::Path),
        Some("/org/freedesktop/DBus".to_string())
    );
}

#[test]
fn parse_interface_from_header() {
    let msg = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();

    assert_eq!(
        msg.get_header_field(HeaderField::Interface),
        Some("org.freedesktop.DBus".to_string())
    );
}

#[test]
fn parse_member_from_header() {
    let msg = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();

    assert_eq!(
        msg.get_header_field(HeaderField::Member),
        Some("Hello".to_string())
    );
}

#[test]
fn parse_sender_from_header() {
    let msg = MessageBuilder::method_call()
        .destination("org.freedesktop.DBus")
        .sender(":1.42")
        .path("/org/freedesktop/DBus")
        .interface("org.freedesktop.DBus")
        .member("Hello")
        .serial(1)
        .build();

    assert_eq!(
        msg.get_header_field(HeaderField::Sender),
        Some(":1.42".to_string())
    );
}
