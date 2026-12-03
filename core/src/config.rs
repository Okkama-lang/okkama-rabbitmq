//! Connection settings. The password is kept out of `Debug` output and is
//! never put into an error message or a URI string.
use crate::error::Error;
use lapin::tcp::{OwnedIdentity, OwnedTLSConfig};
use lapin::uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo, SASLMechanism};
use std::fmt;
use std::path::PathBuf;
use std::time::Duration;

/// TLS: the broker's certificate chain and host name are always verified.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tls {
    /// A PEM file of extra trusted roots, added to the bundled Mozilla roots.
    pub authority: Option<PathBuf>,
    /// A PEM certificate chain (leaf first) and its unencrypted PKCS#8 key,
    /// for client-certificate authentication.
    pub client_identity: Option<(PathBuf, PathBuf)>,
}

/// Automatic reconnection after a lost connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    pub enabled: bool,
    /// The first pause between attempts; it doubles up to `max_delay`.
    pub first_delay: Duration,
    pub max_delay: Duration,
}

impl Default for Recovery {
    fn default() -> Self {
        Self { enabled: true, first_delay: Duration::from_millis(100), max_delay: Duration::from_secs(5) }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub virtual_host: String,
    pub user: String,
    pub password: String,
    pub tls: Option<Tls>,
    /// SASL EXTERNAL: the broker takes the identity from the client certificate.
    pub external_auth: bool,
    /// Heartbeat interval requested from the broker; zero turns heartbeats off.
    pub heartbeat: Duration,
    pub connect_timeout: Duration,
    pub recovery: Recovery,
    /// Shown in the management UI.
    pub connection_name: String,
}

impl Config {
    pub fn new(host: &str, user: &str, password: &str) -> Self {
        Self {
            host: host.to_owned(),
            port: 5672,
            virtual_host: "/".into(),
            user: user.to_owned(),
            password: password.to_owned(),
            tls: None,
            external_auth: false,
            heartbeat: Duration::from_secs(20),
            connect_timeout: Duration::from_secs(10),
            recovery: Recovery::default(),
            connection_name: "okkama-rabbitmq".into(),
        }
    }

    /// Checks the settings before anything is sent.
    pub fn validate(&self) -> Result<(), Error> {
        if self.host.is_empty() {
            return Err(Error::InvalidArgument("host is required".into()));
        }
        if self.port == 0 {
            return Err(Error::InvalidArgument("port must be 1..65535".into()));
        }
        if !self.external_auth && self.user.is_empty() {
            return Err(Error::InvalidArgument("user is required".into()));
        }
        if self.external_auth && self.tls.as_ref().is_none_or(|tls| tls.client_identity.is_none()) {
            return Err(Error::InvalidArgument("EXTERNAL authentication needs TLS with a client certificate".into()));
        }
        if self.heartbeat.as_secs() > u64::from(u16::MAX) {
            return Err(Error::InvalidArgument("heartbeat must be at most 65535 s".into()));
        }
        if self.connect_timeout.is_zero() {
            return Err(Error::InvalidArgument("connect timeout must be positive".into()));
        }
        if self.recovery.first_delay.is_zero() || self.recovery.max_delay < self.recovery.first_delay {
            return Err(Error::InvalidArgument(
                "recovery delays must be positive, the maximum not below the first".into(),
            ));
        }
        Ok(())
    }

    /// The URI lapin connects with, built field by field (nothing is parsed
    /// from text, so a password needs no escaping and never shows in a URI string).
    pub fn uri(&self) -> AMQPUri {
        AMQPUri {
            scheme: if self.tls.is_some() { AMQPScheme::AMQPS } else { AMQPScheme::AMQP },
            authority: AMQPAuthority {
                userinfo: AMQPUserInfo { username: self.user.clone(), password: self.password.clone() },
                host: self.host.clone(),
                port: self.port,
            },
            vhost: self.virtual_host.clone(),
            query: AMQPQueryString {
                heartbeat: Some(self.heartbeat.as_secs() as u16),
                connection_timeout: Some(self.connect_timeout.as_millis().max(1) as u64),
                auth_mechanism: Some(if self.external_auth { SASLMechanism::External } else { SASLMechanism::Plain }),
                ..AMQPQueryString::default()
            },
        }
    }

    /// The TLS material, read from its files.
    pub fn tls_config(&self) -> Result<OwnedTLSConfig, Error> {
        let Some(tls) = &self.tls else {
            return Ok(OwnedTLSConfig::default());
        };
        let cert_chain = match &tls.authority {
            None => None,
            Some(path) => Some(std::fs::read_to_string(path).map_err(|e| {
                Error::InvalidArgument(format!("cannot read the certificate authority file ({})", e.kind()))
            })?),
        };
        let identity = match &tls.client_identity {
            None => None,
            Some((chain, key)) => Some(OwnedIdentity::PKCS8 {
                pem: std::fs::read(chain).map_err(|e| {
                    Error::InvalidArgument(format!("cannot read the client certificate file ({})", e.kind()))
                })?,
                key: std::fs::read(key)
                    .map_err(|e| Error::InvalidArgument(format!("cannot read the client key file ({})", e.kind())))?,
            }),
        };
        Ok(OwnedTLSConfig { identity, cert_chain })
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("virtual_host", &self.virtual_host)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("tls", &self.tls)
            .field("external_auth", &self.external_auth)
            .field("heartbeat", &self.heartbeat)
            .field("connect_timeout", &self.connect_timeout)
            .field("recovery", &self.recovery)
            .field("connection_name", &self.connection_name)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_hides_the_password() {
        let config = Config::new("localhost", "app", "s3cret-test-only");
        let text = format!("{config:?}");
        assert!(!text.contains("s3cret"), "{text}");
        assert!(text.contains("<redacted>"));
    }

    #[test]
    fn the_uri_carries_settings_without_parsing() {
        let mut config = Config::new("broker.example", "app", "p@ss/word:%");
        config.virtual_host = "orders/eu".into();
        config.port = 5671;
        config.tls = Some(Tls::default());
        let uri = config.uri();
        assert_eq!(uri.scheme, AMQPScheme::AMQPS);
        assert_eq!(uri.authority.userinfo.password, "p@ss/word:%");
        assert_eq!(uri.vhost, "orders/eu");
        assert_eq!(uri.query.heartbeat, Some(20));
        assert_eq!(uri.query.auth_mechanism, Some(SASLMechanism::Plain));
    }

    #[test]
    fn settings_are_checked_before_connecting() {
        assert!(Config::new("", "app", "x").validate().is_err());
        assert!(Config::new("h", "", "x").validate().is_err());
        let mut external = Config::new("h", "", "");
        external.external_auth = true;
        assert!(external.validate().is_err(), "EXTERNAL without a client certificate");
        external.tls = Some(Tls { authority: None, client_identity: Some(("c".into(), "k".into())) });
        assert!(external.validate().is_ok());
        let mut delays = Config::new("h", "u", "p");
        delays.recovery.max_delay = Duration::from_millis(1);
        assert!(delays.validate().is_err());
        assert!(Config::new("h", "u", "p").validate().is_ok());
    }

    #[test]
    fn an_unreadable_authority_file_is_an_argument_error_without_contents() {
        let mut config = Config::new("h", "u", "p");
        config.tls = Some(Tls { authority: Some("/nonexistent/ca.pem".into()), client_identity: None });
        match config.tls_config() {
            Err(Error::InvalidArgument(message)) => assert!(message.contains("certificate authority")),
            other => panic!("{other:?}"),
        }
    }
}
