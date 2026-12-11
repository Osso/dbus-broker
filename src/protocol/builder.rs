use bytes::{BufMut, BytesMut};

use super::{Endianness, FixedHeader, HeaderField, Message, MessageFlags, MessageType};

pub struct MessageBuilder {
    message_type: MessageType,
    flags: MessageFlags,
    serial: u32,
    destination: Option<String>,
    path: Option<String>,
    interface: Option<String>,
    member: Option<String>,
    error_name: Option<String>,
    reply_serial: Option<u32>,
    sender: Option<String>,
    signature: Option<String>,
    body: BytesMut,
}

impl MessageBuilder {
    #[cfg(test)]
    pub fn method_call() -> Self {
        Self::new(MessageType::MethodCall)
    }

    pub fn method_return() -> Self {
        let mut builder = Self::new(MessageType::MethodReturn);
        builder.flags = MessageFlags::NO_REPLY_EXPECTED;
        builder
    }

    pub fn error() -> Self {
        let mut builder = Self::new(MessageType::Error);
        builder.flags = MessageFlags::NO_REPLY_EXPECTED;
        builder
    }

    pub fn signal() -> Self {
        let mut builder = Self::new(MessageType::Signal);
        builder.flags = MessageFlags::NO_REPLY_EXPECTED;
        builder
    }

    fn new(message_type: MessageType) -> Self {
        Self {
            message_type,
            flags: MessageFlags::empty(),
            serial: 0,
            destination: None,
            path: None,
            interface: None,
            member: None,
            error_name: None,
            reply_serial: None,
            sender: None,
            signature: None,
            body: BytesMut::new(),
        }
    }

    pub fn serial(mut self, serial: u32) -> Self {
        self.serial = serial;
        self
    }

    pub fn destination(mut self, dest: &str) -> Self {
        self.destination = Some(dest.to_string());
        self
    }

    pub fn path(mut self, path: &str) -> Self {
        self.path = Some(path.to_string());
        self
    }

    pub fn interface(mut self, iface: &str) -> Self {
        self.interface = Some(iface.to_string());
        self
    }

    pub fn member(mut self, member: &str) -> Self {
        self.member = Some(member.to_string());
        self
    }

    pub fn error_name(mut self, name: &str) -> Self {
        self.error_name = Some(name.to_string());
        self
    }

    pub fn reply_serial(mut self, serial: u32) -> Self {
        self.reply_serial = Some(serial);
        self
    }

    pub fn sender(mut self, sender: &str) -> Self {
        self.sender = Some(sender.to_string());
        self
    }

    pub fn arg_string(mut self, s: &str) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('s');

        align_body_to_4(&mut self.body);
        write_string(&mut self.body, s);
        self
    }

    pub fn arg_uint32(mut self, value: u32) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('u');

        align_body_to_4(&mut self.body);
        self.body.put_u32_le(value);
        self
    }

    pub fn arg_bool(mut self, value: bool) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('b');

        align_body_to_4(&mut self.body);
        self.body.put_u32_le(if value { 1 } else { 0 });
        self
    }

    pub fn arg_string_array(mut self, strings: &[&str]) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push_str("as");

        align_body_to_4(&mut self.body);
        let content = build_string_array(strings);
        self.body.put_u32_le(content.len() as u32);
        self.body.extend_from_slice(&content);
        self
    }

    pub fn build(self) -> Message {
        let header_fields = self.build_header_fields();
        let header = self.fixed_header(header_fields.len() as u32);

        Message {
            header,
            header_fields: header_fields.freeze(),
            body: self.body.freeze(),
        }
    }

    fn build_header_fields(&self) -> BytesMut {
        let mut header_fields = BytesMut::new();
        self.write_path_fields(&mut header_fields);
        self.write_member_fields(&mut header_fields);
        self.write_routing_fields(&mut header_fields);
        header_fields
    }

    fn write_path_fields(&self, header_fields: &mut BytesMut) {
        write_optional_header_field(
            header_fields,
            HeaderField::Path,
            self.path.as_deref(),
            b"o",
            write_object_path,
        );
        write_optional_header_field(
            header_fields,
            HeaderField::Interface,
            self.interface.as_deref(),
            b"s",
            write_string,
        );
        write_optional_header_field(
            header_fields,
            HeaderField::Member,
            self.member.as_deref(),
            b"s",
            write_string,
        );
    }

    fn write_member_fields(&self, header_fields: &mut BytesMut) {
        write_optional_header_field(
            header_fields,
            HeaderField::ErrorName,
            self.error_name.as_deref(),
            b"s",
            write_string,
        );
        write_optional_u32_field(header_fields, HeaderField::ReplySerial, self.reply_serial);
        write_optional_header_field(
            header_fields,
            HeaderField::Sender,
            self.sender.as_deref(),
            b"s",
            write_string,
        );
    }

    fn write_routing_fields(&self, header_fields: &mut BytesMut) {
        write_optional_header_field(
            header_fields,
            HeaderField::Destination,
            self.destination.as_deref(),
            b"s",
            write_string,
        );
        write_optional_header_field(
            header_fields,
            HeaderField::Signature,
            self.signature.as_deref(),
            b"g",
            write_signature,
        );
    }

    fn fixed_header(&self, header_fields_length: u32) -> FixedHeader {
        FixedHeader {
            endianness: Endianness::Little,
            message_type: self.message_type,
            flags: self.flags,
            protocol_version: 1,
            body_length: self.body.len() as u32,
            serial: self.serial,
            header_fields_length,
        }
    }
}

fn align_body_to_4(buf: &mut BytesMut) {
    let padding = (4 - (buf.len() % 4)) % 4;
    for _ in 0..padding {
        buf.put_u8(0);
    }
}

fn build_string_array(strings: &[&str]) -> BytesMut {
    let mut content = BytesMut::new();
    for string in strings {
        align_body_to_4(&mut content);
        write_string(&mut content, string);
    }

    content
}

fn write_optional_header_field(
    buf: &mut BytesMut,
    field: HeaderField,
    value: Option<&str>,
    signature: &[u8],
    write_value: fn(&mut BytesMut, &str),
) {
    let Some(value) = value else {
        return;
    };

    write_header_field(buf, field as u8, signature, |buf| write_value(buf, value));
}

fn write_optional_u32_field(buf: &mut BytesMut, field: HeaderField, value: Option<u32>) {
    let Some(value) = value else {
        return;
    };

    write_header_field(buf, field as u8, b"u", |buf| buf.put_u32_le(value));
}

fn write_header_field<F>(buf: &mut BytesMut, code: u8, signature: &[u8], write_value: F)
where
    F: FnOnce(&mut BytesMut),
{
    let padding = (8 - (buf.len() % 8)) % 8;
    for _ in 0..padding {
        buf.put_u8(0);
    }

    buf.put_u8(code);
    buf.put_u8(signature.len() as u8);
    buf.extend_from_slice(signature);
    buf.put_u8(0);

    let alignment = match signature {
        b"s" | b"o" | b"u" => 4,
        b"g" => 1,
        _ => 4,
    };
    if alignment > 1 {
        let padding = (alignment - (buf.len() % alignment)) % alignment;
        for _ in 0..padding {
            buf.put_u8(0);
        }
    }

    write_value(buf);
}

fn write_string(buf: &mut BytesMut, value: &str) {
    let bytes = value.as_bytes();
    buf.put_u32_le(bytes.len() as u32);
    buf.extend_from_slice(bytes);
    buf.put_u8(0);
}

fn write_object_path(buf: &mut BytesMut, value: &str) {
    write_string(buf, value);
}

fn write_signature(buf: &mut BytesMut, value: &str) {
    let bytes = value.as_bytes();
    buf.put_u8(bytes.len() as u8);
    buf.extend_from_slice(bytes);
    buf.put_u8(0);
}
