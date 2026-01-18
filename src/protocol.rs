use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("Invalid endianness byte: {0}")]
    InvalidEndianness(u8),
    #[error("Invalid message type: {0}")]
    InvalidMessageType(u8),
    #[error("Incomplete message")]
    Incomplete,
    #[error("Invalid header field")]
    InvalidHeaderField,
    #[error("Message too large: {0} bytes")]
    MessageTooLarge(u32),
}

impl From<ProtocolError> for std::io::Error {
    fn from(e: ProtocolError) -> Self {
        std::io::Error::new(std::io::ErrorKind::InvalidData, e)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Endianness {
    Little,
    Big,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    Invalid = 0,
    MethodCall = 1,
    MethodReturn = 2,
    Error = 3,
    Signal = 4,
}

impl TryFrom<u8> for MessageType {
    type Error = ProtocolError;

    fn try_from(value: u8) -> Result<Self, <Self as TryFrom<u8>>::Error> {
        match value {
            0 => Ok(MessageType::Invalid),
            1 => Ok(MessageType::MethodCall),
            2 => Ok(MessageType::MethodReturn),
            3 => Ok(MessageType::Error),
            4 => Ok(MessageType::Signal),
            _ => Err(ProtocolError::InvalidMessageType(value)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderField {
    Invalid = 0,
    Path = 1,
    Interface = 2,
    Member = 3,
    ErrorName = 4,
    ReplySerial = 5,
    Destination = 6,
    Sender = 7,
    Signature = 8,
    UnixFds = 9,
}

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy)]
    pub struct MessageFlags: u8 {
        const NO_REPLY_EXPECTED = 0x1;
        const NO_AUTO_START = 0x2;
        const ALLOW_INTERACTIVE_AUTHORIZATION = 0x4;
    }
}

/// Fixed 16-byte header present in every D-Bus message
#[derive(Debug, Clone)]
pub struct FixedHeader {
    pub endianness: Endianness,
    pub message_type: MessageType,
    pub flags: MessageFlags,
    pub protocol_version: u8,
    pub body_length: u32,
    pub serial: u32,
    pub header_fields_length: u32,
}

impl FixedHeader {
    pub const SIZE: usize = 16;

    pub fn parse(buf: &[u8]) -> Result<Self, ProtocolError> {
        if buf.len() < Self::SIZE {
            return Err(ProtocolError::Incomplete);
        }

        let endianness = match buf[0] {
            b'l' => Endianness::Little,
            b'B' => Endianness::Big,
            b => return Err(ProtocolError::InvalidEndianness(b)),
        };

        let message_type = MessageType::try_from(buf[1])?;
        let flags = MessageFlags::from_bits_truncate(buf[2]);
        let protocol_version = buf[3];

        let (body_length, serial, header_fields_length) = match endianness {
            Endianness::Little => (
                u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]),
                u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]),
                u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]),
            ),
            Endianness::Big => (
                u32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]),
                u32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]]),
                u32::from_be_bytes([buf[12], buf[13], buf[14], buf[15]]),
            ),
        };

        // Sanity check
        const MAX_MESSAGE_SIZE: u32 = 128 * 1024 * 1024; // 128 MiB
        if body_length > MAX_MESSAGE_SIZE {
            return Err(ProtocolError::MessageTooLarge(body_length));
        }

        Ok(Self {
            endianness,
            message_type,
            flags,
            protocol_version,
            body_length,
            serial,
            header_fields_length,
        })
    }

    /// Total message size including padding
    pub fn total_size(&self) -> usize {
        let header_fields_padded = align8(self.header_fields_length as usize);
        Self::SIZE + header_fields_padded + self.body_length as usize
    }

    pub fn write(&self, buf: &mut BytesMut) {
        buf.put_u8(match self.endianness {
            Endianness::Little => b'l',
            Endianness::Big => b'B',
        });
        buf.put_u8(self.message_type as u8);
        buf.put_u8(self.flags.bits());
        buf.put_u8(self.protocol_version);

        match self.endianness {
            Endianness::Little => {
                buf.put_u32_le(self.body_length);
                buf.put_u32_le(self.serial);
                buf.put_u32_le(self.header_fields_length);
            }
            Endianness::Big => {
                buf.put_u32(self.body_length);
                buf.put_u32(self.serial);
                buf.put_u32(self.header_fields_length);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct Message {
    pub header: FixedHeader,
    pub header_fields: Bytes,
    pub body: Bytes,
}

impl Message {
    pub fn parse(buf: &mut BytesMut) -> Result<Option<Self>, ProtocolError> {
        if buf.len() < FixedHeader::SIZE {
            return Ok(None);
        }

        let header = FixedHeader::parse(buf)?;
        let total_size = header.total_size();

        if buf.len() < total_size {
            return Ok(None);
        }

        buf.advance(FixedHeader::SIZE);

        let header_fields_padded = align8(header.header_fields_length as usize);
        let header_fields = buf.copy_to_bytes(header_fields_padded);
        let body = buf.copy_to_bytes(header.body_length as usize);

        Ok(Some(Self {
            header,
            header_fields,
            body,
        }))
    }

    pub fn write(&self, buf: &mut BytesMut) {
        self.header.write(buf);
        buf.extend_from_slice(&self.header_fields);
        // Add padding if needed
        let padding = align8(self.header_fields.len()) - self.header_fields.len();
        for _ in 0..padding {
            buf.put_u8(0);
        }
        buf.extend_from_slice(&self.body);
    }
}

/// Align to 8-byte boundary
fn align8(n: usize) -> usize {
    (n + 7) & !7
}

/// SASL authentication state machine
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthState {
    WaitingForAuth,
    WaitingForBegin,
    Authenticated,
}

pub fn parse_auth_line(line: &str) -> Option<AuthResponse> {
    let line = line.trim();
    if line == "AUTH EXTERNAL" {
        // Two-step auth: no UID provided, need to request DATA
        Some(AuthResponse::AuthExternalNoUid)
    } else if line.starts_with("AUTH EXTERNAL ") {
        // One-step auth: UID provided directly
        Some(AuthResponse::AuthExternal)
    } else if line == "AUTH" {
        Some(AuthResponse::AuthAnonymous)
    } else if line == "BEGIN" {
        Some(AuthResponse::Begin)
    } else if line.starts_with("NEGOTIATE_UNIX_FD") {
        Some(AuthResponse::NegotiateUnixFd)
    } else if line.starts_with("DATA") {
        Some(AuthResponse::Data)
    } else {
        None
    }
}

#[derive(Debug)]
pub enum AuthResponse {
    AuthExternal,
    AuthExternalNoUid,
    AuthAnonymous,
    Begin,
    NegotiateUnixFd,
    Data,
}

// ============================================================================
// Message Builder
// ============================================================================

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
        // Update signature
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('s');

        // Align to 4 bytes before writing (strings need 4-byte alignment for length prefix)
        let padding = (4 - (self.body.len() % 4)) % 4;
        for _ in 0..padding {
            self.body.put_u8(0);
        }

        // Write string to body: u32 length + bytes + NUL
        // Note: No trailing padding - padding is only added BEFORE the next element
        let bytes = s.as_bytes();
        self.body.put_u32_le(bytes.len() as u32);
        self.body.extend_from_slice(bytes);
        self.body.put_u8(0); // NUL terminator

        self
    }

    pub fn arg_uint32(mut self, v: u32) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('u');

        // Align to 4 bytes
        let padding = (4 - (self.body.len() % 4)) % 4;
        for _ in 0..padding {
            self.body.put_u8(0);
        }

        self.body.put_u32_le(v);
        self
    }

    pub fn arg_bool(mut self, v: bool) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push('b');

        // Align to 4 bytes
        let padding = (4 - (self.body.len() % 4)) % 4;
        for _ in 0..padding {
            self.body.put_u8(0);
        }

        self.body.put_u32_le(if v { 1 } else { 0 });
        self
    }

    pub fn arg_string_array(mut self, strings: &[&str]) -> Self {
        let sig = self.signature.get_or_insert_with(String::new);
        sig.push_str("as");

        // Align to 4 bytes for array length
        let padding = (4 - (self.body.len() % 4)) % 4;
        for _ in 0..padding {
            self.body.put_u8(0);
        }

        // Calculate array content length
        let mut content = BytesMut::new();
        for s in strings {
            // Align to 4 bytes
            let padding = (4 - (content.len() % 4)) % 4;
            for _ in 0..padding {
                content.put_u8(0);
            }

            let bytes = s.as_bytes();
            content.put_u32_le(bytes.len() as u32);
            content.extend_from_slice(bytes);
            content.put_u8(0);
        }

        self.body.put_u32_le(content.len() as u32);
        self.body.extend_from_slice(&content);
        self
    }

    pub fn build(self) -> Message {
        let mut header_fields = BytesMut::new();

        // Write header fields array
        // Each field is: BYTE code, VARIANT value
        // Variant is: SIGNATURE, then value

        if let Some(ref path) = self.path {
            write_header_field(&mut header_fields, HeaderField::Path as u8, b"o", |buf| {
                write_object_path(buf, path);
            });
        }

        if let Some(ref iface) = self.interface {
            write_header_field(&mut header_fields, HeaderField::Interface as u8, b"s", |buf| {
                write_string(buf, iface);
            });
        }

        if let Some(ref member) = self.member {
            write_header_field(&mut header_fields, HeaderField::Member as u8, b"s", |buf| {
                write_string(buf, member);
            });
        }

        if let Some(ref error) = self.error_name {
            write_header_field(&mut header_fields, HeaderField::ErrorName as u8, b"s", |buf| {
                write_string(buf, error);
            });
        }

        if let Some(serial) = self.reply_serial {
            write_header_field(&mut header_fields, HeaderField::ReplySerial as u8, b"u", |buf| {
                buf.put_u32_le(serial);
            });
        }

        // Note: SENDER before DESTINATION matches dbus-daemon behavior
        if let Some(ref sender) = self.sender {
            write_header_field(&mut header_fields, HeaderField::Sender as u8, b"s", |buf| {
                write_string(buf, sender);
            });
        }

        if let Some(ref dest) = self.destination {
            write_header_field(&mut header_fields, HeaderField::Destination as u8, b"s", |buf| {
                write_string(buf, dest);
            });
        }

        if let Some(ref sig) = self.signature {
            write_header_field(&mut header_fields, HeaderField::Signature as u8, b"g", |buf| {
                write_signature(buf, sig);
            });
        }

        let header = FixedHeader {
            endianness: Endianness::Little,
            message_type: self.message_type,
            flags: self.flags,
            protocol_version: 1,
            body_length: self.body.len() as u32,
            serial: self.serial,
            header_fields_length: header_fields.len() as u32,
        };

        Message {
            header,
            header_fields: header_fields.freeze(),
            body: self.body.freeze(),
        }
    }
}

fn write_header_field<F>(buf: &mut BytesMut, code: u8, signature: &[u8], write_value: F)
where
    F: FnOnce(&mut BytesMut),
{
    // Align to 8 bytes (struct alignment)
    let padding = (8 - (buf.len() % 8)) % 8;
    for _ in 0..padding {
        buf.put_u8(0);
    }

    // Field code
    buf.put_u8(code);

    // Variant signature
    buf.put_u8(signature.len() as u8);
    buf.extend_from_slice(signature);
    buf.put_u8(0); // NUL

    // Align for value based on type
    // 's', 'o' (strings) and 'u' (uint32) need 4-byte alignment
    // 'g' (signature) has 1-byte alignment (no padding needed)
    let alignment = match signature {
        b"s" | b"o" | b"u" => 4,
        b"g" => 1,
        _ => 4, // default to 4
    };
    if alignment > 1 {
        let padding = (alignment - (buf.len() % alignment)) % alignment;
        for _ in 0..padding {
            buf.put_u8(0);
        }
    }

    // Value
    write_value(buf);
}

fn write_string(buf: &mut BytesMut, s: &str) {
    let bytes = s.as_bytes();
    buf.put_u32_le(bytes.len() as u32);
    buf.extend_from_slice(bytes);
    buf.put_u8(0);
}

fn write_object_path(buf: &mut BytesMut, s: &str) {
    write_string(buf, s);
}

fn write_signature(buf: &mut BytesMut, s: &str) {
    let bytes = s.as_bytes();
    buf.put_u8(bytes.len() as u8);
    buf.extend_from_slice(bytes);
    buf.put_u8(0);
}

// ============================================================================
// Message field extraction
// ============================================================================

impl Message {
    /// Get a string header field value
    pub fn get_header_field(&self, field: HeaderField) -> Option<String> {
        let field_code = field as u8;
        let mut pos = 0;
        let data = &self.header_fields[..];

        while pos < data.len() {
            // Align to 8 bytes
            pos = align8(pos);
            if pos >= data.len() {
                break;
            }

            let code = data[pos];
            pos += 1;

            if pos >= data.len() {
                break;
            }

            // Read variant signature
            let sig_len = data[pos] as usize;
            pos += 1;
            if pos + sig_len >= data.len() {
                break;
            }
            let sig = &data[pos..pos + sig_len];
            pos += sig_len + 1; // +1 for NUL

            // Align to value alignment (4 for strings, 4 for uint32)
            pos = (pos + 3) & !3;

            if code == field_code {
                // Parse value based on signature
                if sig == b"s" || sig == b"o" {
                    return self.read_string_at(pos);
                } else if sig == b"g" {
                    return self.read_signature_at(pos);
                }
            } else {
                // Skip value
                if sig == b"s" || sig == b"o" {
                    if pos + 4 > data.len() {
                        break;
                    }
                    let len = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
                    pos += 4 + len + 1; // length + string + NUL
                } else if sig == b"u" {
                    pos += 4;
                } else if sig == b"g" {
                    if pos >= data.len() {
                        break;
                    }
                    let len = data[pos] as usize;
                    pos += 1 + len + 1;
                }
            }
        }

        None
    }

    fn read_string_at(&self, pos: usize) -> Option<String> {
        let data = &self.header_fields[..];
        if pos + 4 > data.len() {
            return None;
        }
        let len = u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
        if pos + 4 + len > data.len() {
            return None;
        }
        String::from_utf8(data[pos + 4..pos + 4 + len].to_vec()).ok()
    }

    fn read_signature_at(&self, pos: usize) -> Option<String> {
        let data = &self.header_fields[..];
        if pos >= data.len() {
            return None;
        }
        let len = data[pos] as usize;
        if pos + 1 + len > data.len() {
            return None;
        }
        String::from_utf8(data[pos + 1..pos + 1 + len].to_vec()).ok()
    }

    /// Get the destination header field
    pub fn destination(&self) -> Option<String> {
        self.get_header_field(HeaderField::Destination)
    }

    /// Get the path header field
    pub fn path(&self) -> Option<String> {
        self.get_header_field(HeaderField::Path)
    }

    /// Get the interface header field
    pub fn interface(&self) -> Option<String> {
        self.get_header_field(HeaderField::Interface)
    }

    /// Get the member header field
    pub fn member(&self) -> Option<String> {
        self.get_header_field(HeaderField::Member)
    }

    /// Get the sender header field
    pub fn sender(&self) -> Option<String> {
        self.get_header_field(HeaderField::Sender)
    }

    /// Get the error name (for error messages)
    pub fn get_error_name(&self) -> Option<String> {
        self.get_header_field(HeaderField::ErrorName)
    }

    /// Read body as a single string
    pub fn read_body_string(&self) -> Option<String> {
        if self.body.len() < 4 {
            return None;
        }
        let len = u32::from_le_bytes([self.body[0], self.body[1], self.body[2], self.body[3]]) as usize;
        if self.body.len() < 4 + len {
            return None;
        }
        String::from_utf8(self.body[4..4 + len].to_vec()).ok()
    }

    /// Read body as a single uint32
    pub fn read_body_uint32(&self) -> Option<u32> {
        if self.body.len() < 4 {
            return None;
        }
        Some(u32::from_le_bytes([self.body[0], self.body[1], self.body[2], self.body[3]]))
    }

    /// Read uint32 at a specific offset (with 4-byte alignment)
    pub fn read_body_uint32_at_offset(&self, offset: usize) -> Option<u32> {
        // Align to 4 bytes
        let aligned = (offset + 3) & !3;
        if aligned + 4 > self.body.len() {
            return None;
        }
        Some(u32::from_le_bytes([
            self.body[aligned],
            self.body[aligned + 1],
            self.body[aligned + 2],
            self.body[aligned + 3],
        ]))
    }

    /// Read body as a boolean (D-Bus boolean is 4 bytes)
    pub fn read_body_bool(&self) -> Option<bool> {
        self.read_body_uint32().map(|v| v != 0)
    }

    /// Read body as an array of strings
    pub fn read_body_string_array(&self) -> Option<Vec<String>> {
        if self.body.len() < 4 {
            return None;
        }

        // Array length in bytes
        let array_len = u32::from_le_bytes([
            self.body[0],
            self.body[1],
            self.body[2],
            self.body[3],
        ]) as usize;

        let mut pos = 4;
        let end = pos + array_len;
        let mut result = Vec::new();

        while pos < end && pos + 4 <= self.body.len() {
            // Align to 4 bytes
            pos = (pos + 3) & !3;

            if pos + 4 > self.body.len() {
                break;
            }

            let str_len = u32::from_le_bytes([
                self.body[pos],
                self.body[pos + 1],
                self.body[pos + 2],
                self.body[pos + 3],
            ]) as usize;
            pos += 4;

            if pos + str_len > self.body.len() {
                break;
            }

            if let Ok(s) = String::from_utf8(self.body[pos..pos + str_len].to_vec()) {
                result.push(s);
            }
            pos += str_len + 1; // +1 for NUL
        }

        Some(result)
    }
}
