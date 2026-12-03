//! Consuming with manual acknowledgement and a prefetch limit.
//!
//! A consumer owns one channel. When the channel or the connection breaks,
//! the next `next()` subscribes again on a new channel (recovering the
//! connection if needed). Deliveries of the old channel become stale: the
//! broker requeues them by itself and they come back with `redelivered` set.
//! A delivery that is dropped while unsettled is requeued (`basic.nack` with
//! requeue), so a forgotten or cancelled delivery never blocks the prefetch
//! window (docs/design.md, "Deliveries").
use crate::client::Client;
use crate::error::{Error, describe};
use crate::fields::{Field, Message, Properties, short, table};
use futures_core::Stream;
use lapin::options::{
    BasicAckOptions, BasicCancelOptions, BasicConsumeOptions, BasicNackOptions, BasicQosOptions, BasicRejectOptions,
};
use lapin::{Acker, Channel};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

#[derive(Default)]
struct State {
    channel: Option<Channel>,
    stream: Option<lapin::Consumer>,
}

pub struct Consumer {
    client: Arc<Client>,
    queue: String,
    prefetch: u16,
    exclusive: bool,
    arguments: Vec<(String, Field)>,
    state: tokio::sync::Mutex<State>,
    closed: AtomicBool,
    closing: Notify,
    subscriptions: AtomicU64,
}

impl std::fmt::Debug for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer")
            .field("queue", &self.queue)
            .field("prefetch", &self.prefetch)
            .field("exclusive", &self.exclusive)
            .field("subscriptions", &self.subscriptions.load(Ordering::SeqCst))
            .finish()
    }
}

impl Consumer {
    /// Subscribes to `queue` with at most `prefetch` unacknowledged
    /// deliveries (0 means no limit, which RabbitMQ advises against).
    pub async fn open(
        client: Arc<Client>,
        queue: &str,
        prefetch: u16,
        exclusive: bool,
        arguments: Vec<(String, Field)>,
        deadline: Instant,
    ) -> Result<Arc<Consumer>, Error> {
        if queue.is_empty() {
            return Err(Error::InvalidArgument("the consumer needs a queue name".into()));
        }
        short("the queue name", queue)?;
        table(&arguments)?;
        let consumer = Arc::new(Consumer {
            client,
            queue: queue.to_owned(),
            prefetch,
            exclusive,
            arguments,
            state: tokio::sync::Mutex::new(State::default()),
            closed: AtomicBool::new(false),
            closing: Notify::new(),
            subscriptions: AtomicU64::new(0),
        });
        {
            let mut state = consumer.state.lock().await;
            consumer.subscribe(&mut state, deadline).await?;
        }
        Ok(consumer)
    }

    pub fn closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.client.closed()
    }

    /// How many times this consumer subscribed (1, +1 per resubscription).
    pub fn subscriptions(&self) -> u64 {
        self.subscriptions.load(Ordering::SeqCst)
    }

    async fn subscribe(&self, state: &mut State, deadline: Instant) -> Result<(), Error> {
        state.stream = None;
        // A channel left from an interrupted subscription is never reused.
        if let Some(old) = state.channel.take() {
            close_later(old);
        }
        let (channel, _) = self.client.channel(deadline).await?;
        state.channel = Some(channel.clone());
        match timeout_at(deadline, channel.basic_qos(self.prefetch, BasicQosOptions::default())).await {
            Err(_) => return Err(Error::Unavailable("the deadline passed while setting the prefetch".into())),
            Ok(Err(error)) => {
                return Err(Error::Unavailable(format!("cannot set the prefetch ({})", describe(&error))));
            }
            Ok(Ok(())) => {}
        }
        let options = BasicConsumeOptions { no_local: false, no_ack: false, exclusive: self.exclusive, nowait: false };
        let consume =
            channel.basic_consume(short("the queue name", &self.queue)?, "".into(), options, table(&self.arguments)?);
        match timeout_at(deadline, consume).await {
            Err(_) => Err(Error::Unavailable("the deadline passed while subscribing".into())),
            Ok(Err(error)) => match Error::after_sending(&error) {
                refused @ Error::Refused { .. } => {
                    state.channel = None;
                    Err(refused)
                }
                _ => Err(Error::Unavailable(format!("cannot subscribe ({})", describe(&error)))),
            },
            Ok(Ok(stream)) => {
                state.stream = Some(stream);
                self.subscriptions.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        }
    }

    /// The next delivery, or none when `deadline` passes first. Subscribes
    /// again (and recovers the connection) when the channel was lost.
    pub async fn next(&self, deadline: Instant) -> Result<Option<Delivery>, Error> {
        if self.closed() {
            return Err(Error::Closed);
        }
        let Ok(mut state) = timeout_at(deadline, self.state.lock()).await else {
            return Ok(None);
        };
        loop {
            if self.closed() {
                return Err(Error::Closed);
            }
            let live = state.stream.is_some() && state.channel.as_ref().is_some_and(|c| c.status().connected());
            if !live {
                self.subscribe(&mut state, deadline).await?;
            }
            let channel = state.channel.clone().expect("subscribed");
            let stream = state.stream.as_mut().expect("subscribed");
            let item = tokio::select! {
                item = timeout_at(deadline, std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx))) => item,
                () = self.closing.notified() => return Err(Error::Closed),
            };
            match item {
                Err(_) => return Ok(None),
                Ok(Some(Ok(delivery))) => return Ok(Some(Delivery::new(delivery, channel))),
                Ok(Some(Err(_))) => {
                    state.stream = None;
                }
                Ok(None) => {
                    state.stream = None;
                    if channel.status().connected() && self.client.connected() {
                        // basic.cancel from the broker: the queue was deleted
                        // or its node went away.
                        if let Some(old) = state.channel.take() {
                            close_later(old);
                        }
                        return Err(Error::ConsumerCancelled(
                            "the broker cancelled the consumer (was the queue deleted?)".into(),
                        ));
                    }
                }
            }
        }
    }

    /// Cancels the subscription and closes the channel within `limit`. The
    /// broker requeues every unacknowledged delivery; deliveries the program
    /// still holds become stale.
    pub async fn close(&self, limit: Duration) {
        self.closed.store(true, Ordering::SeqCst);
        self.closing.notify_waiters();
        let _ = tokio::time::timeout(limit, async {
            let mut state = self.state.lock().await;
            let stream = state.stream.take();
            if let Some(channel) = state.channel.take()
                && channel.status().connected()
            {
                if let Some(stream) = stream {
                    let _ = channel.basic_cancel(stream.tag(), BasicCancelOptions::default()).await;
                }
                let _ = channel.close(200, "consumer closed".into()).await;
            }
        })
        .await;
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        if let Some(channel) = self.state.get_mut().channel.take() {
            close_later(channel);
        }
    }
}

fn close_later(channel: Channel) {
    if channel.status().connected() {
        crate::runtime::runtime().spawn(async move {
            let _ = tokio::time::timeout(Duration::from_secs(2), channel.close(200, "closed".into())).await;
        });
    }
}

/// One received message with its acknowledgement handle.
pub struct Delivery {
    message: Message,
    acker: Mutex<Option<Acker>>,
    channel: Channel,
}

impl std::fmt::Debug for Delivery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Delivery")
            .field("exchange", &self.message.exchange)
            .field("routing_key", &self.message.routing_key)
            .field("delivery_tag", &self.message.delivery_tag)
            .field("redelivered", &self.message.redelivered)
            .field("body_bytes", &self.message.body.len())
            .finish()
    }
}

#[derive(Clone, Copy)]
enum Settle {
    Ack,
    Nack { requeue: bool },
    Reject { requeue: bool },
}

impl Delivery {
    fn new(delivery: lapin::message::Delivery, channel: Channel) -> Self {
        let message = Message {
            exchange: delivery.exchange.as_str().to_owned(),
            routing_key: delivery.routing_key.as_str().to_owned(),
            redelivered: delivery.redelivered,
            delivery_tag: delivery.delivery_tag,
            properties: Properties::from_basic(&delivery.properties),
            body: delivery.data,
        };
        Self { message, acker: Mutex::new(Some(delivery.acker)), channel }
    }

    pub fn message(&self) -> &Message {
        &self.message
    }

    /// Whether it was acknowledged, rejected or requeued through this handle.
    pub fn settled(&self) -> bool {
        self.acker.lock().unwrap_or_else(|p| p.into_inner()).is_none()
    }

    /// Whether its channel is gone (the broker requeues it by itself).
    pub fn stale(&self) -> bool {
        !self.channel.status().connected()
            || self.acker.lock().unwrap_or_else(|p| p.into_inner()).as_ref().is_some_and(Acker::poisoned)
    }

    async fn settle(&self, how: Settle, deadline: Instant) -> Result<(), Error> {
        let acker = {
            let mut slot = self.acker.lock().unwrap_or_else(|p| p.into_inner());
            match slot.as_ref() {
                None => return Err(Error::AlreadySettled),
                Some(acker) if acker.poisoned() || !self.channel.status().connected() => {
                    return Err(Error::StaleDelivery);
                }
                Some(_) => slot.take().expect("checked"),
            }
        };
        let sent = async {
            match how {
                Settle::Ack => acker.ack(BasicAckOptions::default()).await,
                Settle::Nack { requeue } => acker.nack(BasicNackOptions { multiple: false, requeue }).await,
                Settle::Reject { requeue } => acker.reject(BasicRejectOptions { requeue }).await,
            }
        };
        match timeout_at(deadline, sent).await {
            Err(_) => Err(Error::Unknown("the deadline passed while sending the acknowledgement".into())),
            Ok(Err(error)) => Err(Error::Unknown(format!("sending the acknowledgement failed ({})", describe(&error)))),
            Ok(Ok(true)) => Ok(()),
            Ok(Ok(false)) if acker.poisoned() => Err(Error::StaleDelivery),
            Ok(Ok(false)) => Err(Error::AlreadySettled),
        }
    }

    /// basic.ack: the broker forgets the message.
    pub async fn ack(&self, deadline: Instant) -> Result<(), Error> {
        self.settle(Settle::Ack, deadline).await
    }

    /// basic.nack: requeue it, or drop it (dead-lettered when the queue has
    /// a dead-letter exchange).
    pub async fn nack(&self, requeue: bool, deadline: Instant) -> Result<(), Error> {
        self.settle(Settle::Nack { requeue }, deadline).await
    }

    /// basic.reject: like nack, for one message.
    pub async fn reject(&self, requeue: bool, deadline: Instant) -> Result<(), Error> {
        self.settle(Settle::Reject { requeue }, deadline).await
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        let acker = self.acker.get_mut().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(acker) = acker
            && acker.usable()
            && self.channel.status().connected()
        {
            crate::runtime::runtime().spawn(async move {
                let _ = acker.nack(BasicNackOptions { multiple: false, requeue: true }).await;
            });
        }
    }
}
