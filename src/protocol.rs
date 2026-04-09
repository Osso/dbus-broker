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
        if self.body.len() < 4 {
            return None;
        }
        let len =
            u32::from_le_bytes([self.body[0], self.body[1], self.body[2], self.body[3]]) as usize;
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
        Some(u32::from_le_bytes([
            self.body[0],
            self.body[1],
            self.body[2],
            self.body[3],
        ]))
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
        let array_len =
            u32::from_le_bytes([self.body[0], self.body[1], self.body[2], self.body[3]]) as usize;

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
