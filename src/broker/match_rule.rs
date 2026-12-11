use crate::protocol::{Message, MessageType};

/// A D-Bus match rule for filtering signals
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchRule {
    pub rule_string: String,
    pub message_type: Option<String>,
    pub sender: Option<String>,
    pub interface: Option<String>,
    pub member: Option<String>,
    pub path: Option<String>,
    pub destination: Option<String>,
}

impl MatchRule {
    pub fn parse(rule: &str) -> Result<Self, String> {
        let mut match_rule = Self {
            rule_string: rule.to_string(),
            message_type: None,
            sender: None,
            interface: None,
            member: None,
            path: None,
            destination: None,
        };

        for part in rule.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }

            let (key, value) = part
                .split_once('=')
                .ok_or_else(|| format!("Invalid match rule part: {}", part))?;
            let value = value.trim_matches('\'').trim_matches('"');

            match key {
                "type" => match_rule.message_type = Some(value.to_string()),
                "sender" => match_rule.sender = Some(value.to_string()),
                "interface" => match_rule.interface = Some(value.to_string()),
                "member" => match_rule.member = Some(value.to_string()),
                "path" => match_rule.path = Some(value.to_string()),
                "destination" => match_rule.destination = Some(value.to_string()),
                _ => {}
            }
        }

        Ok(match_rule)
    }

    pub fn matches(&self, msg: &Message) -> bool {
        self.matches_message_type(msg)
            && matches_value(&self.sender, msg.sender().as_deref())
            && matches_value(&self.interface, msg.interface().as_deref())
            && matches_value(&self.member, msg.member().as_deref())
            && matches_value(&self.path, msg.path().as_deref())
            && matches_value(&self.destination, msg.destination().as_deref())
    }

    fn matches_message_type(&self, msg: &Message) -> bool {
        let Some(expected) = self.message_type.as_deref() else {
            return true;
        };

        message_type_name(msg.header.message_type).is_some_and(|actual| actual == expected)
    }
}

fn matches_value(expected: &Option<String>, actual: Option<&str>) -> bool {
    match expected.as_deref() {
        Some(expected) => actual == Some(expected),
        None => true,
    }
}

fn message_type_name(message_type: MessageType) -> Option<&'static str> {
    match message_type {
        MessageType::Signal => Some("signal"),
        MessageType::MethodCall => Some("method_call"),
        MessageType::MethodReturn => Some("method_return"),
        MessageType::Error => Some("error"),
        #[cfg(test)]
        MessageType::Invalid => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::MessageBuilder;

    #[test]
    fn parse_handles_quotes_empty_parts_and_unknown_keys() {
        let rule = MatchRule::parse(
            "type='signal', sender=\"org.example.App\", interface='org.example.Interface', ,unknown='ignored'",
        )
        .unwrap();

        assert_eq!(rule.message_type.as_deref(), Some("signal"));
        assert_eq!(rule.sender.as_deref(), Some("org.example.App"));
        assert_eq!(rule.interface.as_deref(), Some("org.example.Interface"));
        assert_eq!(rule.member, None);
    }

    #[test]
    fn parse_rejects_parts_without_equals() {
        let error = MatchRule::parse("type='signal',broken").unwrap_err();
        assert!(error.contains("Invalid match rule part: broken"));
    }

    #[test]
    fn matches_all_supported_fields() {
        let message = MessageBuilder::signal()
            .sender(":1.4")
            .destination(":1.5")
            .path("/org/example")
            .interface("org.example.Interface")
            .member("Changed")
            .build();
        let rule = MatchRule::parse(
            "type='signal',sender=':1.4',destination=':1.5',path='/org/example',interface='org.example.Interface',member='Changed'",
        )
        .unwrap();

        assert!(rule.matches(&message));

        let wrong_member = MatchRule::parse("member='Other'").unwrap();
        assert!(!wrong_member.matches(&message));

        let wrong_type = MatchRule::parse("type='method_call'").unwrap();
        assert!(!wrong_type.matches(&message));
    }

    #[test]
    fn invalid_message_type_never_matches_specific_type() {
        let message = MessageBuilder::method_call().build();
        let rule = MatchRule::parse("type='invalid'").unwrap();

        assert!(!rule.matches(&message));
        assert_eq!(message_type_name(MessageType::Invalid), None);
    }
}
