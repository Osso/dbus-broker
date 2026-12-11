use super::{HeaderField, Message, align8};

struct ParsedHeaderField<'a> {
    code: u8,
    signature: &'a [u8],
    value_pos: usize,
    next_pos: usize,
}

impl Message {
    pub fn get_header_field(&self, field: HeaderField) -> Option<String> {
        let field_code = field as u8;
        let data = &self.header_fields[..];
        let mut pos = 0;

        while let Some(parsed) = next_header_field(data, pos) {
            if parsed.code == field_code {
                return field_value(self, parsed.signature, parsed.value_pos);
            }

            pos = parsed.next_pos;
        }

        None
    }

    pub fn destination(&self) -> Option<String> {
        self.get_header_field(HeaderField::Destination)
    }

    pub fn path(&self) -> Option<String> {
        self.get_header_field(HeaderField::Path)
    }

    pub fn interface(&self) -> Option<String> {
        self.get_header_field(HeaderField::Interface)
    }

    pub fn member(&self) -> Option<String> {
        self.get_header_field(HeaderField::Member)
    }

    pub fn sender(&self) -> Option<String> {
        self.get_header_field(HeaderField::Sender)
    }

    #[cfg(test)]
    pub fn get_error_name(&self) -> Option<String> {
        self.get_header_field(HeaderField::ErrorName)
    }

    fn read_string_at(&self, pos: usize) -> Option<String> {
        let data = &self.header_fields[..];
        let len = read_u32(data, pos)? as usize;
        let start = pos + 4;
        let end = start + len;
        String::from_utf8(data.get(start..end)?.to_vec()).ok()
    }

    fn read_signature_at(&self, pos: usize) -> Option<String> {
        let data = &self.header_fields[..];
        let len = *data.get(pos)? as usize;
        let start = pos + 1;
        let end = start + len;
        String::from_utf8(data.get(start..end)?.to_vec()).ok()
    }
}

fn next_header_field(data: &[u8], pos: usize) -> Option<ParsedHeaderField<'_>> {
    let mut pos = align8(pos);
    let code = *data.get(pos)?;
    pos += 1;

    let sig_len = *data.get(pos)? as usize;
    pos += 1;

    let sig_end = pos + sig_len;
    let signature = data.get(pos..sig_end)?;
    pos = sig_end + 1;
    pos = (pos + 3) & !3;

    let next_pos = skip_header_value(data, pos, signature)?;
    Some(ParsedHeaderField {
        code,
        signature,
        value_pos: pos,
        next_pos,
    })
}

fn field_value(message: &Message, signature: &[u8], value_pos: usize) -> Option<String> {
    match signature {
        b"s" | b"o" => message.read_string_at(value_pos),
        b"g" => message.read_signature_at(value_pos),
        _ => None,
    }
}

fn skip_header_value(data: &[u8], pos: usize, signature: &[u8]) -> Option<usize> {
    match signature {
        b"s" | b"o" => {
            let len = read_u32(data, pos)? as usize;
            Some(pos + 4 + len + 1)
        }
        b"u" => Some(pos + 4),
        b"g" => {
            let len = *data.get(pos)? as usize;
            Some(pos + 1 + len + 1)
        }
        _ => None,
    }
}

fn read_u32(data: &[u8], pos: usize) -> Option<u32> {
    Some(u32::from_le_bytes([
        *data.get(pos)?,
        *data.get(pos + 1)?,
        *data.get(pos + 2)?,
        *data.get(pos + 3)?,
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::MessageBuilder;

    #[test]
    fn extracts_error_name_and_signature_fields() {
        let message = MessageBuilder::error()
            .error_name("org.example.Error")
            .reply_serial(7)
            .arg_string("boom")
            .build();

        assert_eq!(
            message.get_error_name(),
            Some("org.example.Error".to_string())
        );
        assert_eq!(
            message.get_header_field(HeaderField::Signature),
            Some("s".to_string())
        );
        assert_eq!(message.get_header_field(HeaderField::ReplySerial), None);
    }

    #[test]
    fn malformed_or_unsupported_header_fields_return_none() {
        assert!(next_header_field(&[], 0).is_none());
        assert!(next_header_field(&[HeaderField::Destination as u8, 1, b's'], 0).is_none());
        assert_eq!(
            field_value(&MessageBuilder::method_call().build(), b"u", 0),
            None
        );
        assert_eq!(skip_header_value(&[0, 0, 0], 0, b"s"), None);
        assert_eq!(skip_header_value(&[3, b'a'], 0, b"g"), Some(5));
        assert_eq!(read_u32(&[1, 2, 3], 0), None);
    }
}
