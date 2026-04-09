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
        _ => None,
    }
}
