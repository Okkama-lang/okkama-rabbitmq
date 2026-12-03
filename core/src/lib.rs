//! The RabbitMQ side of okkama-rabbitmq: a connection with recovery and a
//! recorded topology, confirmed publishing, consumers with manual
//! acknowledgement, and failure classification, over the lapin client. The
//! Okkama SDK glue lives in the `native` crate; this crate does not depend on
//! it, so it builds and tests on its own. See ../docs/design.md.
pub mod client;
pub mod config;
pub mod consumer;
pub mod error;
pub mod fields;
pub mod publisher;
pub mod runtime;

pub use client::{Client, ExchangeSpec, QueueInfo, QueueSpec};
pub use config::{Config, Recovery, Tls};
pub use consumer::{Consumer, Delivery};
pub use error::Error;
pub use fields::{Field, Message, Properties};
pub use publisher::{Published, Publisher};
pub use runtime::{block_on, runtime};
/// The deadline type of every operation.
pub use tokio::time::Instant;
