//! Failures, grouped by what they say about the operation: refused before
//! anything was sent, refused by the broker (no effect), or sent with an
//! unknown outcome. Messages are written by the adapter. They never hold a
//! password, a URI or a message body. A broker's reply text is forwarded,
//! because RabbitMQ puts only entity names and the virtual host into it.
use lapin::ErrorKind;
use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Refused before sending: a bad setting or argument.
    InvalidArgument(String),
    /// No connection could be opened (refused, unreachable, timeout). Nothing was sent.
    ConnectFailed(String),
    /// The TLS handshake or certificate verification failed. Nothing was sent.
    Tls(String),
    /// The broker refused the credentials or the virtual host. Nothing was sent.
    Auth(String),
    /// The connection is down and was not recovered within the deadline (or
    /// recovery is off). The operation was not sent.
    Unavailable(String),
    /// The broker refused the operation with an AMQP reply code (403, 404,
    /// 405, 406, ...) and closed the channel. It did not take effect.
    Refused { code: u16, text: String },
    /// The operation was sent, or may have been, and no answer arrived: the
    /// connection broke or the deadline passed. It may have taken effect.
    /// The adapter never sends it again.
    Unknown(String),
    /// The broker cancelled the consumer (its queue was deleted, or the node
    /// holding it went away).
    ConsumerCancelled(String),
    /// The object was closed.
    Closed,
    /// An acknowledgement for a delivery whose channel is gone. The broker
    /// requeues such a delivery by itself; it comes back marked redelivered.
    StaleDelivery,
    /// The delivery was already acknowledged, rejected or requeued.
    AlreadySettled,
    /// The caller cancelled the operation (an Okkama task cancellation or a
    /// `Within`/`Before` limit). Its outcome is unknown.
    Cancelled,
}

impl Error {
    /// The code the native layer reports as `NativeFailure.code()`.
    pub fn code(&self) -> &'static str {
        match self {
            Error::InvalidArgument(_) => "invalid_argument",
            Error::ConnectFailed(_) => "connect_failed",
            Error::Tls(_) => "tls_failed",
            Error::Auth(_) => "auth_failed",
            Error::Unavailable(_) => "unavailable",
            Error::Refused { .. } => "refused",
            Error::Unknown(_) => "unknown_outcome",
            Error::ConsumerCancelled(_) => "consumer_cancelled",
            Error::Closed => "closed",
            Error::StaleDelivery => "stale_delivery",
            Error::AlreadySettled => "already_settled",
            Error::Cancelled => "cancelled",
        }
    }

    /// The message the native layer reports. For `Refused` it is
    /// `"<code> <reply text>"`, so the wrapper can split it.
    pub fn message(&self) -> String {
        match self {
            Error::InvalidArgument(m)
            | Error::ConnectFailed(m)
            | Error::Tls(m)
            | Error::Auth(m)
            | Error::Unavailable(m)
            | Error::Unknown(m)
            | Error::ConsumerCancelled(m) => m.clone(),
            Error::Refused { code, text } => format!("{code} {text}"),
            Error::Closed => "the object is closed".into(),
            Error::StaleDelivery => "the delivery's channel is gone; the broker requeues the message by itself".into(),
            Error::AlreadySettled => "the delivery was already acknowledged, rejected or requeued".into(),
            Error::Cancelled => "the operation was cancelled; its outcome is unknown".into(),
        }
    }

    /// Whether the broker refused with a reply code, and which.
    pub fn reply_code(&self) -> Option<u16> {
        match self {
            Error::Refused { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// A failure of an operation that was handed to the broker on one
    /// channel with nothing else in flight there: a channel-level reply code
    /// is the broker's answer to it (no effect), and so is a connection-level
    /// refusal of the command (503, 530, 540, 541; RabbitMQ 4 answers a
    /// transient non-exclusive queue with 541). Anything else, a forced close
    /// (320) or a broken connection, leaves the outcome unknown.
    pub fn after_sending(error: &lapin::Error) -> Self {
        match error.kind() {
            ErrorKind::ProtocolError(amqp)
                if error.is_amqp_soft_error() || matches!(amqp.get_id(), 503 | 530 | 540 | 541) =>
            {
                Error::Refused { code: amqp.get_id(), text: amqp.get_message().to_string() }
            }
            _ => Error::Unknown(describe(error)),
        }
    }

    /// A failure while opening a connection: nothing was sent.
    pub fn connecting(error: &lapin::Error) -> Self {
        match error.kind() {
            ErrorKind::ProtocolError(amqp) => {
                let code = amqp.get_id();
                let text = amqp.get_message().to_string();
                match code {
                    403 => Error::Auth(format!("the broker refused the login ({code} {text})")),
                    530 => Error::Auth(format!("the broker refused the virtual host ({code} {text})")),
                    _ => Error::ConnectFailed(format!("the broker closed the connection ({code} {text})")),
                }
            }
            ErrorKind::IOError(io) => {
                let tls = io.get_ref().is_some_and(|inner| inner.is::<rustls::Error>())
                    || io
                        .get_ref()
                        .and_then(|inner| inner.downcast_ref::<std::io::Error>())
                        .is_some_and(|inner| inner.get_ref().is_some_and(|deeper| deeper.is::<rustls::Error>()));
                let certificate = io
                    .get_ref()
                    .and_then(|inner| inner.downcast_ref::<rustls::Error>())
                    .is_some_and(|e| matches!(e, rustls::Error::InvalidCertificate(_)));
                if certificate {
                    Error::Tls("the broker's certificate failed verification".into())
                } else if tls {
                    Error::Tls(format!("TLS failed ({})", io.kind()))
                } else if io.kind() == std::io::ErrorKind::InvalidData || io.kind() == std::io::ErrorKind::InvalidInput
                {
                    Error::Tls(format!("TLS setup failed ({})", io.kind()))
                } else {
                    Error::ConnectFailed(format!("cannot reach the broker ({})", io.kind()))
                }
            }
            ErrorKind::AuthProviderError(_) => Error::Auth("the authentication mechanism failed".into()),
            ErrorKind::InvalidProtocolVersion(_) => Error::ConnectFailed("the server does not speak AMQP 0-9-1".into()),
            _ => Error::ConnectFailed(format!("connecting failed ({})", describe(error))),
        }
    }

    /// Whether a failure while connecting is worth retrying during recovery.
    pub fn transient(&self) -> bool {
        matches!(self, Error::ConnectFailed(_) | Error::Unavailable(_))
    }
}

/// A lapin error as text with no credentials: lapin 4.13 never puts them in
/// its errors, and the adapter never puts a URI into one.
pub fn describe(error: &lapin::Error) -> String {
    match error.kind() {
        ErrorKind::ProtocolError(amqp) => format!("{} {}", amqp.get_id(), amqp.get_message()),
        ErrorKind::IOError(io) => format!("I/O error ({})", io.kind()),
        ErrorKind::InvalidChannelState(state, _) => format!("the channel is {state:?}"),
        ErrorKind::InvalidConnectionState(state) => format!("the connection is {state:?}"),
        ErrorKind::MissingHeartbeatError => "the broker missed its heartbeats".into(),
        _ => error.to_string(),
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for Error {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_are_stable() {
        assert_eq!(Error::Refused { code: 404, text: "NOT_FOUND".into() }.code(), "refused");
        assert_eq!(Error::Unknown("x".into()).code(), "unknown_outcome");
        assert_eq!(Error::StaleDelivery.code(), "stale_delivery");
        assert_eq!(Error::Cancelled.code(), "cancelled");
    }

    #[test]
    fn a_refusal_message_starts_with_its_code() {
        let e = Error::Refused { code: 406, text: "PRECONDITION_FAILED - inequivalent arg".into() };
        assert_eq!(e.message(), "406 PRECONDITION_FAILED - inequivalent arg");
        assert_eq!(e.reply_code(), Some(406));
    }

    #[test]
    fn only_connection_failures_are_retried() {
        assert!(Error::ConnectFailed("x".into()).transient());
        assert!(!Error::Auth("x".into()).transient());
        assert!(!Error::Tls("x".into()).transient());
        assert!(!Error::Refused { code: 404, text: String::new() }.transient());
    }

    fn protocol(kind: lapin::protocol::AMQPErrorKind) -> lapin::Error {
        lapin::ErrorKind::ProtocolError(lapin::protocol::AMQPError::new(kind, "TEXT".into())).into()
    }

    #[test]
    fn broker_answers_to_a_command_are_refusals_and_forced_closes_are_unknown() {
        use lapin::protocol::{AMQPErrorKind, AMQPHardError, AMQPSoftError};
        let not_found = protocol(AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND));
        assert_eq!(Error::after_sending(&not_found).reply_code(), Some(404));
        let internal = protocol(AMQPErrorKind::Hard(AMQPHardError::INTERNALERROR));
        assert_eq!(Error::after_sending(&internal).reply_code(), Some(541));
        let forced = protocol(AMQPErrorKind::Hard(AMQPHardError::CONNECTIONFORCED));
        assert!(matches!(Error::after_sending(&forced), Error::Unknown(_)));
    }

    #[test]
    fn io_failures_while_connecting_are_connection_failures() {
        let error = lapin::Error::from(std::io::Error::from(std::io::ErrorKind::ConnectionRefused));
        assert!(matches!(Error::connecting(&error), Error::ConnectFailed(_)));
        assert!(matches!(Error::after_sending(&error), Error::Unknown(_)));
    }
}
