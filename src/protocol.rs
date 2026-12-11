mod auth;
mod builder;
mod header_fields;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use thiserror::Error;

pub use auth::{AuthResponse, AuthState, parse_auth_line};
pub use builder::MessageBuilder;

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
    #[cfg(test)]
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
            #[cfg(test)]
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
    Path = 1,
    Interface = 2,
    Member = 3,
    ErrorName = 4,
    ReplySerial = 5,
    Destination = 6,
    Sender = 7,
    Signature = 8,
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

        let endianness = parse_endianness(buf[0])?;
        let message_type = MessageType::try_from(buf[1])?;
        let flags = MessageFlags::from_bits_truncate(buf[2]);
        let protocol_version = buf[3];
        let (body_length, serial, header_fields_length) = parse_lengths(endianness, buf);
        validate_body_length(body_length)?;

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
impl Message {
    /// Read body as a single string
    pub fn read_body_string(&self) -> Option<String> {
        let len = read_le_u32(&self.body, 0)? as usize;
        let data = self.body.get(4..4 + len)?;
        String::from_utf8(data.to_vec()).ok()
    }

    /// Read body as a single uint32
    #[cfg(test)]
    pub fn read_body_uint32(&self) -> Option<u32> {
        read_le_u32(&self.body, 0)
    }

    /// Read uint32 at a specific offset (with 4-byte alignment)
    pub fn read_body_uint32_at_offset(&self, offset: usize) -> Option<u32> {
        let aligned = align4(offset);
        read_le_u32(&self.body, aligned)
    }

    /// Read body as a boolean (D-Bus boolean is 4 bytes)
    #[cfg(test)]
    pub fn read_body_bool(&self) -> Option<bool> {
        self.read_body_uint32().map(|v| v != 0)
    }

    /// Read body as an array of strings
    #[cfg(test)]
    pub fn read_body_string_array(&self) -> Option<Vec<String>> {
        let array_len = read_le_u32(&self.body, 0)? as usize;
        let mut pos = 4;
        let end = pos + array_len;
        let mut result = Vec::new();

        while pos < end {
            pos = align4(pos);
            let str_len = read_le_u32(&self.body, pos)? as usize;
            pos += 4;

            let data = self.body.get(pos..pos + str_len)?;
            if let Ok(s) = String::from_utf8(data.to_vec()) {
                result.push(s);
            }
            pos += str_len + 1; // +1 for NUL terminator
        }

        Some(result)
    }
}

/// Read a little-endian u32 at `offset`, returning None if out of bounds.
fn read_le_u32(buf: &[u8], offset: usize) -> Option<u32> {
    let bytes = buf.get(offset..offset + 4)?;
    Some(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

/// Align to 4-byte boundary
fn align4(n: usize) -> usize {
    (n + 3) & !3
}

fn parse_endianness(byte: u8) -> Result<Endianness, ProtocolError> {
    match byte {
        b'l' => Ok(Endianness::Little),
        b'B' => Ok(Endianness::Big),
        other => Err(ProtocolError::InvalidEndianness(other)),
    }
}

fn parse_lengths(endianness: Endianness, buf: &[u8]) -> (u32, u32, u32) {
    match endianness {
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
    }
}

fn validate_body_length(body_length: u32) -> Result<(), ProtocolError> {
    const MAX_MESSAGE_SIZE: u32 = 128 * 1024 * 1024;
    if body_length > MAX_MESSAGE_SIZE {
        return Err(ProtocolError::MessageTooLarge(body_length));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn little_header(body_length: u32, serial: u32, fields_length: u32) -> [u8; 16] {
        let mut header = [0u8; 16];
        header[0] = b'l';
        header[1] = MessageType::MethodCall as u8;
        header[3] = 1;
        header[4..8].copy_from_slice(&body_length.to_le_bytes());
        header[8..12].copy_from_slice(&serial.to_le_bytes());
        header[12..16].copy_from_slice(&fields_length.to_le_bytes());
        header
    }

    fn big_header(body_length: u32, serial: u32, fields_length: u32) -> [u8; 16] {
        let mut header = [0u8; 16];
        header[0] = b'B';
        header[1] = MessageType::Signal as u8;
        header[3] = 1;
        header[4..8].copy_from_slice(&body_length.to_be_bytes());
        header[8..12].copy_from_slice(&serial.to_be_bytes());
        header[12..16].copy_from_slice(&fields_length.to_be_bytes());
        header
    }

    #[test]
    fn fixed_header_parses_little_and_big_endian_lengths() {
        let little = FixedHeader::parse(&little_header(4, 7, 8)).unwrap();
        assert_eq!(little.endianness, Endianness::Little);
        assert_eq!(little.message_type, MessageType::MethodCall);
        assert_eq!(little.body_length, 4);
        assert_eq!(little.serial, 7);
        assert_eq!(little.header_fields_length, 8);
        assert_eq!(little.total_size(), FixedHeader::SIZE + 8 + 4);

        let big = FixedHeader::parse(&big_header(12, 9, 6)).unwrap();
        assert_eq!(big.endianness, Endianness::Big);
        assert_eq!(big.message_type, MessageType::Signal);
        assert_eq!(big.body_length, 12);
        assert_eq!(big.serial, 9);
        assert_eq!(big.header_fields_length, 6);
        assert_eq!(big.total_size(), FixedHeader::SIZE + 8 + 12);
    }

    #[test]
    fn fixed_header_rejects_invalid_or_incomplete_headers() {
        assert!(matches!(
            FixedHeader::parse(&[0; 4]),
            Err(ProtocolError::Incomplete)
        ));

        let mut invalid_endian = little_header(0, 1, 0);
        invalid_endian[0] = b'x';
        assert!(matches!(
            FixedHeader::parse(&invalid_endian),
            Err(ProtocolError::InvalidEndianness(b'x'))
        ));

        let mut invalid_type = little_header(0, 1, 0);
        invalid_type[1] = 99;
        assert!(matches!(
            FixedHeader::parse(&invalid_type),
            Err(ProtocolError::InvalidMessageType(99))
        ));

        assert!(matches!(
            FixedHeader::parse(&little_header(128 * 1024 * 1024 + 1, 1, 0)),
            Err(ProtocolError::MessageTooLarge(_))
        ));
    }

    #[test]
    fn message_parse_waits_for_complete_message_and_round_trips() {
        let message = MessageBuilder::method_call()
            .path("/org/example")
            .interface("org.example")
            .member("Ping")
            .serial(11)
            .arg_string("hello")
            .build();
        let mut encoded = BytesMut::new();
        message.write(&mut encoded);

        let mut partial = encoded[..encoded.len() - 1].into();
        assert!(Message::parse(&mut partial).unwrap().is_none());

        let mut full = encoded.clone();
        let parsed = Message::parse(&mut full).unwrap().unwrap();
        assert_eq!(parsed.path(), Some("/org/example".to_string()));
        assert_eq!(parsed.interface(), Some("org.example".to_string()));
        assert_eq!(parsed.member(), Some("Ping".to_string()));
        assert_eq!(parsed.read_body_string(), Some("hello".to_string()));
        assert!(full.is_empty());
    }

    #[test]
    fn body_readers_handle_uint_bool_arrays_and_truncation() {
        let uint = MessageBuilder::method_return().arg_uint32(42).build();
        assert_eq!(uint.read_body_uint32(), Some(42));
        assert_eq!(uint.read_body_bool(), Some(true));
        assert_eq!(uint.read_body_uint32_at_offset(1), None);

        let array = MessageBuilder::method_return()
            .arg_string_array(&["one", "two"])
            .build();
        assert_eq!(
            array.read_body_string_array(),
            Some(vec!["one".to_string(), "two".to_string()])
        );

        let truncated = Message {
            header: FixedHeader {
                endianness: Endianness::Little,
                message_type: MessageType::MethodReturn,
                flags: MessageFlags::empty(),
                protocol_version: 1,
                body_length: 3,
                serial: 1,
                header_fields_length: 0,
            },
            header_fields: Bytes::new(),
            body: Bytes::from_static(&[10, 0, 0]),
        };
        assert_eq!(truncated.read_body_string(), None);
        assert_eq!(truncated.read_body_string_array(), None);
    }
}
