//! Message properties, headers and declaration arguments.
//!
//! Field values cross into Okkama as text, a 64-bit integer or a boolean.
//! Received header values of other AMQP types (floats, decimals, byte
//! arrays, nested arrays and tables, such as RabbitMQ's `x-death`) are left
//! out and counted in [`Properties::skipped_headers`].
use crate::error::Error;
use lapin::BasicProperties;
use lapin::types::{AMQPValue, FieldTable, LongString, ShortString};

/// One header or argument value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Field {
    Text(String),
    Int(i64),
    Bool(bool),
}

/// The basic properties of a message. `None` leaves a property unset.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Properties {
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    /// true: delivery mode 2 (persistent), false: 1 (transient).
    pub persistent: Option<bool>,
    /// 0..=255; RabbitMQ uses 0..=x-max-priority of the queue.
    pub priority: Option<u8>,
    pub correlation_id: Option<String>,
    pub reply_to: Option<String>,
    /// Per-message TTL in milliseconds, as AMQP text.
    pub expiration: Option<String>,
    pub message_id: Option<String>,
    /// Seconds since the Unix epoch.
    pub timestamp: Option<u64>,
    pub kind: Option<String>,
    pub user_id: Option<String>,
    pub app_id: Option<String>,
    pub headers: Vec<(String, Field)>,
    /// Received headers of a type Okkama does not get (see the module doc).
    pub skipped_headers: usize,
}

/// A text value of a short string (at most 255 bytes).
pub fn short(what: &str, value: &str) -> Result<ShortString, Error> {
    ShortString::try_new(value).map_err(|_| Error::InvalidArgument(format!("{what} must be at most 255 bytes")))
}

fn short_opt(what: &str, value: &Option<String>) -> Result<Option<ShortString>, Error> {
    value.as_deref().map(|v| short(what, v)).transpose()
}

/// A field table from named values. A name may appear once.
pub fn table(fields: &[(String, Field)]) -> Result<FieldTable, Error> {
    let mut table = FieldTable::default();
    for (name, value) in fields {
        if name.is_empty() {
            return Err(Error::InvalidArgument("a header or argument name must not be empty".into()));
        }
        let key = short("a header or argument name", name)?;
        if table.contains_key(name) {
            return Err(Error::InvalidArgument(format!("the name {name} appears twice")));
        }
        let value = match value {
            Field::Text(text) => AMQPValue::LongString(LongString::from(text.as_bytes().to_vec())),
            Field::Int(number) => AMQPValue::LongLongInt(*number),
            Field::Bool(flag) => AMQPValue::Boolean(*flag),
        };
        table.insert(key, value);
    }
    Ok(table)
}

/// The values of a received table that Okkama can hold, and how many it cannot.
pub fn untable(table: &FieldTable) -> (Vec<(String, Field)>, usize) {
    let mut fields = Vec::new();
    let mut skipped = 0;
    for (name, value) in table.inner() {
        let field = match value {
            AMQPValue::Boolean(v) => Some(Field::Bool(*v)),
            AMQPValue::ShortShortInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::ShortShortUInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::ShortInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::ShortUInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::LongInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::LongUInt(v) => Some(Field::Int(i64::from(*v))),
            AMQPValue::LongLongInt(v) => Some(Field::Int(*v)),
            AMQPValue::Timestamp(v) => i64::try_from(*v).ok().map(Field::Int),
            AMQPValue::ShortString(v) => Some(Field::Text(v.as_str().to_owned())),
            AMQPValue::LongString(v) => String::from_utf8(v.as_bytes().to_vec()).ok().map(Field::Text),
            _ => None,
        };
        match field {
            Some(field) => fields.push((name.as_str().to_owned(), field)),
            None => skipped += 1,
        }
    }
    (fields, skipped)
}

impl Properties {
    /// The lapin properties; every text is checked against AMQP's limits.
    pub fn to_basic(&self) -> Result<BasicProperties, Error> {
        let mut basic = BasicProperties::default();
        if let Some(v) = short_opt("content type", &self.content_type)? {
            basic = basic.with_content_type(v);
        }
        if let Some(v) = short_opt("content encoding", &self.content_encoding)? {
            basic = basic.with_content_encoding(v);
        }
        if let Some(persistent) = self.persistent {
            basic = basic.with_delivery_mode(if persistent { 2 } else { 1 });
        }
        if let Some(priority) = self.priority {
            basic = basic.with_priority(priority);
        }
        if let Some(v) = short_opt("correlation id", &self.correlation_id)? {
            basic = basic.with_correlation_id(v);
        }
        if let Some(v) = short_opt("reply to", &self.reply_to)? {
            basic = basic.with_reply_to(v);
        }
        if let Some(expiration) = &self.expiration {
            if expiration.is_empty() || !expiration.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Error::InvalidArgument("expiration must be a number of milliseconds".into()));
            }
            basic = basic.with_expiration(short("expiration", expiration)?);
        }
        if let Some(v) = short_opt("message id", &self.message_id)? {
            basic = basic.with_message_id(v);
        }
        if let Some(timestamp) = self.timestamp {
            basic = basic.with_timestamp(timestamp);
        }
        if let Some(v) = short_opt("type", &self.kind)? {
            basic = basic.with_type(v);
        }
        if let Some(v) = short_opt("user id", &self.user_id)? {
            basic = basic.with_user_id(v);
        }
        if let Some(v) = short_opt("app id", &self.app_id)? {
            basic = basic.with_app_id(v);
        }
        if !self.headers.is_empty() {
            basic = basic.with_headers(table(&self.headers)?);
        }
        Ok(basic)
    }

    /// The properties of a received message.
    pub fn from_basic(basic: &BasicProperties) -> Self {
        let text = |v: &Option<ShortString>| v.as_ref().map(|s| s.as_str().to_owned());
        let (headers, skipped_headers) = basic.headers().as_ref().map(untable).unwrap_or_default();
        Self {
            content_type: text(basic.content_type()),
            content_encoding: text(basic.content_encoding()),
            persistent: basic.delivery_mode().map(|mode| mode == 2),
            priority: *basic.priority(),
            correlation_id: text(basic.correlation_id()),
            reply_to: text(basic.reply_to()),
            expiration: text(basic.expiration()),
            message_id: text(basic.message_id()),
            timestamp: *basic.timestamp(),
            kind: text(basic.kind()),
            user_id: text(basic.user_id()),
            app_id: text(basic.app_id()),
            headers,
            skipped_headers,
        }
    }
}

/// A message as received: where it came from, its properties and body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub exchange: String,
    pub routing_key: String,
    pub redelivered: bool,
    pub delivery_tag: u64,
    pub properties: Properties,
    pub body: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_survive_a_round_trip() {
        let properties = Properties {
            content_type: Some("application/json".into()),
            persistent: Some(true),
            priority: Some(5),
            correlation_id: Some("c-1".into()),
            expiration: Some("60000".into()),
            timestamp: Some(1_700_000_000),
            kind: Some("order.created".into()),
            headers: vec![
                ("tenant".into(), Field::Text("eu".into())),
                ("attempt".into(), Field::Int(-3)),
                ("urgent".into(), Field::Bool(true)),
            ],
            ..Properties::default()
        };
        let back = Properties::from_basic(&properties.to_basic().unwrap());
        assert_eq!(back.content_type.as_deref(), Some("application/json"));
        assert_eq!(back.persistent, Some(true));
        assert_eq!(back.priority, Some(5));
        assert_eq!(back.expiration.as_deref(), Some("60000"));
        assert_eq!(back.timestamp, Some(1_700_000_000));
        assert_eq!(back.kind.as_deref(), Some("order.created"));
        let mut headers = back.headers.clone();
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            headers,
            vec![
                ("attempt".into(), Field::Int(-3)),
                ("tenant".into(), Field::Text("eu".into())),
                ("urgent".into(), Field::Bool(true)),
            ]
        );
        assert_eq!(back.skipped_headers, 0);
    }

    #[test]
    fn over_long_short_strings_are_refused_not_panicking() {
        let properties = Properties { message_id: Some("x".repeat(256)), ..Properties::default() };
        assert!(matches!(properties.to_basic(), Err(Error::InvalidArgument(_))));
        assert!(short("name", &"y".repeat(255)).is_ok());
    }

    #[test]
    fn expiration_must_be_milliseconds() {
        for bad in ["", "-1", "1.5", "soon"] {
            let properties = Properties { expiration: Some(bad.into()), ..Properties::default() };
            assert!(properties.to_basic().is_err(), "{bad}");
        }
    }

    #[test]
    fn duplicate_and_empty_names_are_refused() {
        assert!(table(&[("a".into(), Field::Int(1)), ("a".into(), Field::Int(2))]).is_err());
        assert!(table(&[(String::new(), Field::Int(1))]).is_err());
    }

    #[test]
    fn unsupported_received_values_are_counted() {
        let mut received = FieldTable::default();
        received.insert("count".into(), AMQPValue::LongInt(7));
        received.insert("ratio".into(), AMQPValue::Double(0.5));
        received.insert("x-death".into(), AMQPValue::FieldArray(Default::default()));
        let (fields, skipped) = untable(&received);
        assert_eq!(fields, vec![("count".into(), Field::Int(7))]);
        assert_eq!(skipped, 2);
    }
}
