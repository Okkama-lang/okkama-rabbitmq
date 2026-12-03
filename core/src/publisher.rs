//! Publishing with publisher confirms on a channel of its own.
//!
//! Every publish waits for the broker's confirmation and reports one of four
//! outcomes. A publish is never sent twice by this crate: when the channel or
//! connection breaks, or the deadline passes, before the confirmation, the
//! outcome is `Unknown` and the caller decides (docs/design.md, "No replay").
use crate::client::Client;
use crate::error::{Error, describe};
use crate::fields::{Properties, short};
use lapin::options::{BasicPublishOptions, ConfirmSelectOptions};
use lapin::{Channel, Confirmation};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

/// What the broker said about one publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Published {
    /// The broker took responsibility for the message (routed, or not
    /// mandatory and dropped by routing as AMQP allows).
    Confirmed,
    /// Mandatory and unroutable: the broker returned it (basic.return) and
    /// put it in no queue.
    Returned { code: u16, text: String },
    /// The broker refused responsibility (basic.nack), for example a queue
    /// with `x-overflow: reject-publish` that is full. Not stored.
    Nacked,
    /// Sent, or possibly sent, with no confirmation: the connection or
    /// channel broke, or the deadline passed. It may be in a queue.
    Unknown(String),
}

impl Published {
    /// `[kind]`, `[kind, code, text]` or `[kind, reason]`, for the native layer.
    pub fn parts(&self) -> Vec<String> {
        match self {
            Published::Confirmed => vec!["confirmed".into()],
            Published::Returned { code, text } => vec!["returned".into(), code.to_string(), text.clone()],
            Published::Nacked => vec!["nacked".into()],
            Published::Unknown(reason) => vec!["unknown".into(), reason.clone()],
        }
    }
}

#[derive(Debug)]
pub struct Publisher {
    client: Arc<Client>,
    channel: tokio::sync::Mutex<Option<(Channel, u64)>>,
    closed: AtomicBool,
    channels: AtomicU64,
    sent: AtomicU64,
}

impl Publisher {
    /// Opens the publisher's channel in confirm mode.
    pub async fn open(client: Arc<Client>, deadline: Instant) -> Result<Arc<Publisher>, Error> {
        let publisher = Arc::new(Publisher {
            client,
            channel: tokio::sync::Mutex::new(None),
            closed: AtomicBool::new(false),
            channels: AtomicU64::new(0),
            sent: AtomicU64::new(0),
        });
        publisher.ready(deadline).await?;
        Ok(publisher)
    }

    /// How many channels this publisher opened (1, +1 per replacement).
    pub fn channels(&self) -> u64 {
        self.channels.load(Ordering::SeqCst)
    }

    /// How many basic.publish frames this publisher handed to lapin: one per
    /// `publish` call that got that far, never more (nothing is re-sent).
    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }

    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.client.closed()
    }

    /// The confirm-mode channel, opened again when the old one is gone.
    /// Nothing of a publish has been sent when this fails.
    async fn ready(&self, deadline: Instant) -> Result<Channel, Error> {
        if self.closed() {
            return Err(Error::Closed);
        }
        let mut slot = timeout_at(deadline, self.channel.lock())
            .await
            .map_err(|_| Error::Unavailable("the deadline passed while waiting for the publisher's channel".into()))?;
        if let Some((channel, generation)) = slot.as_ref()
            && *generation == self.client.generation()
            && channel.status().connected()
            && self.client.connected()
        {
            return Ok(channel.clone());
        }
        *slot = None;
        let (channel, generation) = self.client.channel(deadline).await?;
        match timeout_at(deadline, channel.confirm_select(ConfirmSelectOptions::default())).await {
            Err(_) => return Err(Error::Unavailable("the deadline passed while enabling confirms".into())),
            Ok(Err(error)) => return Err(Error::Unavailable(format!("cannot enable confirms ({})", describe(&error)))),
            Ok(Ok(())) => {}
        }
        self.channels.fetch_add(1, Ordering::SeqCst);
        *slot = Some((channel.clone(), generation));
        Ok(channel)
    }

    /// Publishes one message and waits for its confirmation until `deadline`.
    /// Errors mean nothing was sent; every outcome after sending is a
    /// `Published`, `Unknown` included.
    pub async fn publish(
        &self,
        exchange: &str,
        routing_key: &str,
        body: Vec<u8>,
        properties: &Properties,
        mandatory: bool,
        deadline: Instant,
    ) -> Result<Published, Error> {
        let exchange = short("the exchange name", exchange)?;
        let routing_key = short("the routing key", routing_key)?;
        let properties = properties.to_basic()?;
        let channel = self.ready(deadline).await?;
        if !channel.status().connected() {
            return Err(Error::Unavailable("the publisher's channel closed before sending".into()));
        }
        let options = BasicPublishOptions { mandatory, immediate: false };
        self.sent.fetch_add(1, Ordering::SeqCst);
        let confirm = match timeout_at(
            deadline,
            channel.basic_publish(exchange, routing_key, options, &body, properties),
        )
        .await
        {
            Err(_) => return Ok(Published::Unknown("the deadline passed while sending".into())),
            Ok(Err(error)) => return Ok(Published::Unknown(format!("sending failed ({})", describe(&error)))),
            Ok(Ok(confirm)) => confirm,
        };
        Ok(match timeout_at(deadline, confirm).await {
            Err(_) => Published::Unknown("no confirmation before the deadline".into()),
            Ok(Err(error)) => {
                Published::Unknown(format!("the channel failed before the confirmation ({})", describe(&error)))
            }
            Ok(Ok(Confirmation::Ack(None))) => Published::Confirmed,
            Ok(Ok(Confirmation::Ack(Some(returned)))) => {
                Published::Returned { code: returned.reply_code, text: returned.reply_text.as_str().to_owned() }
            }
            Ok(Ok(Confirmation::Nack(_))) => Published::Nacked,
            Ok(Ok(Confirmation::NotRequested)) => Published::Unknown("the channel was not in confirm mode".into()),
        })
    }

    /// Waits up to `limit` for outstanding confirmations, then closes the
    /// channel. Publishes still unconfirmed then stay unknown to their callers.
    pub async fn close(&self, limit: Duration) {
        self.closed.store(true, Ordering::SeqCst);
        let taken = self.channel.lock().await.take();
        if let Some((channel, _)) = taken
            && channel.status().connected()
        {
            let _ = tokio::time::timeout(limit, async {
                let _ = channel.wait_for_confirms().await;
                let _ = channel.close(200, "publisher closed".into()).await;
            })
            .await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outcomes_flatten_for_okkama() {
        assert_eq!(Published::Confirmed.parts(), vec!["confirmed"]);
        assert_eq!(
            Published::Returned { code: 312, text: "NO_ROUTE".into() }.parts(),
            vec!["returned", "312", "NO_ROUTE"]
        );
        assert_eq!(Published::Nacked.parts(), vec!["nacked"]);
        assert_eq!(Published::Unknown("x".into()).parts(), vec!["unknown", "x"]);
    }
}
