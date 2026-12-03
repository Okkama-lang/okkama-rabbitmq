//! `rabbitmq/native`: the ABI-1 surface of okkama-rabbitmq. Thin glue over
//! `rabbitmq_core`: every network operation is `#[native(blocking)]`, runs on
//! the core's Tokio runtime and watches the host's cancellation request
//! (`&Cancel`), so a cancelled task or a `Within` limit releases the caller
//! within a few milliseconds. Core errors become `Failure { code, message }`;
//! the Okkama wrapper (`src/rabbitmq.ok`) turns them into `RabbitError`.
//!
//! Field arrays (headers, arguments) are parallel: names, kinds (0 text,
//! 1 integer, 2 boolean), texts and integers, all of one length.
use okkama_ext::{Cancel, Failure, Shared, extension, native, state};
use rabbitmq_core::{
    Client, Config, Consumer as CoreConsumer, Delivery as CoreDelivery, Error, ExchangeSpec, Field, Instant,
    Properties, Publisher as CorePublisher, QueueSpec, Tls, block_on,
};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

/// A connection that recovers.
#[state(shared)]
pub struct Connection(Arc<Client>);

/// A publisher: one confirm-mode channel.
#[state(shared)]
pub struct Publisher(Arc<CorePublisher>);

/// A consumer: one channel with a subscription.
#[state(shared)]
pub struct Consumer(Arc<CoreConsumer>);

/// One received message.
#[state(shared)]
pub struct Delivery(Arc<CoreDelivery>);

fn fail(error: Error) -> Failure {
    Failure::new(error.code(), error.message())
}

fn invalid(message: &str) -> Failure {
    Failure::new("invalid_argument", message)
}

fn wait<T: Send + 'static>(
    cancel: &Cancel,
    future: impl std::future::Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Failure> {
    block_on(future, &|| cancel.requested()).map_err(fail)
}

fn millis(ms: i64, what: &str) -> Result<Duration, Failure> {
    if !(1..=86_400_000).contains(&ms) {
        return Err(invalid(&format!("{what} must be 1..86400000 ms")));
    }
    Ok(Duration::from_millis(ms as u64))
}

fn deadline(ms: i64) -> Result<Instant, Failure> {
    Ok(Instant::now() + millis(ms, "the timeout")?)
}

fn fields(
    names: Vec<String>,
    kinds: Vec<i64>,
    texts: Vec<String>,
    ints: Vec<i64>,
) -> Result<Vec<(String, Field)>, Failure> {
    let count = names.len();
    if kinds.len() != count || texts.len() != count || ints.len() != count {
        return Err(invalid("field arrays differ in length"));
    }
    names
        .into_iter()
        .zip(kinds)
        .zip(texts.into_iter().zip(ints))
        .map(|((name, kind), (text, int))| {
            let value = match kind {
                0 => Field::Text(text),
                1 => Field::Int(int),
                2 => Field::Bool(int != 0),
                _ => return Err(invalid("unknown field kind")),
            };
            Ok((name, value))
        })
        .collect()
}

fn path(text: &str) -> Option<PathBuf> {
    (!text.is_empty()).then(|| PathBuf::from(text))
}

// ---- connections ------------------------------------------------------------

/// Opens a connection. `authority`, `certificate` and `key` are PEM file
/// paths ("" for none); `heartbeat_ms` 0 turns heartbeats off.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn connect(
    host: &str,
    port: i64,
    virtual_host: &str,
    user: &str,
    password: Vec<u8>,
    tls: bool,
    authority: &str,
    certificate: &str,
    key: &str,
    external: bool,
    heartbeat_ms: i64,
    connect_ms: i64,
    recovery: bool,
    recovery_first_ms: i64,
    recovery_max_ms: i64,
    name: &str,
    cancel: &Cancel,
) -> Result<Connection, Failure> {
    let port = u16::try_from(port).ok().filter(|p| *p > 0).ok_or_else(|| invalid("port must be 1..65535"))?;
    let password = String::from_utf8(password).map_err(|_| invalid("the password must be UTF-8"))?;
    let mut config = Config::new(host, user, &password);
    config.port = port;
    config.virtual_host = virtual_host.to_owned();
    if !tls && (!authority.is_empty() || !certificate.is_empty() || !key.is_empty()) {
        return Err(invalid("certificates need TLS"));
    }
    config.tls = tls.then(|| Tls { authority: path(authority), client_identity: path(certificate).zip(path(key)) });
    if tls && certificate.is_empty() != key.is_empty() {
        return Err(invalid("a client certificate needs its key and the other way round"));
    }
    config.external_auth = external;
    if !(0..=65_535_000).contains(&heartbeat_ms) {
        return Err(invalid("heartbeat must be 0..65535 s"));
    }
    config.heartbeat = Duration::from_millis(heartbeat_ms as u64);
    config.connect_timeout = millis(connect_ms, "the connect timeout")?;
    config.recovery.enabled = recovery;
    config.recovery.first_delay = millis(recovery_first_ms, "the first recovery delay")?;
    config.recovery.max_delay = millis(recovery_max_ms, "the longest recovery delay")?;
    config.connection_name = name.to_owned();
    wait(cancel, Client::connect(config)).map(Connection)
}

/// Closes the connection within `timeout_ms`; the broker requeues
/// unacknowledged deliveries. Later operations fail `closed`.
#[native(blocking)]
fn close(connection: Shared<Connection>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let limit = millis(timeout_ms, "the close timeout")?;
    let client = connection.0.clone();
    wait(cancel, async move { client.close(limit).await })
}

/// Whether the connection is open now.
#[native]
fn connected(connection: &Connection) -> bool {
    connection.0.connected()
}

/// How many times the connection was reopened after a loss.
#[native]
fn recoveries(connection: &Connection) -> i64 {
    connection.0.recoveries() as i64
}

#[native(release)]
fn release_connection(connection: Shared<Connection>) {
    drop(connection);
}

// ---- topology -----------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn declare_exchange(
    connection: Shared<Connection>,
    name: &str,
    kind: &str,
    durable: bool,
    auto_delete: bool,
    internal: bool,
    names: Vec<String>,
    kinds: Vec<i64>,
    texts: Vec<String>,
    ints: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let spec = ExchangeSpec {
        name: name.to_owned(),
        kind: kind.to_owned(),
        durable,
        auto_delete,
        internal,
        arguments: fields(names, kinds, texts, ints)?,
    };
    let (client, until) = (connection.0.clone(), deadline(timeout_ms)?);
    wait(cancel, async move { client.declare_exchange(spec, until).await })
}

/// Whether the exchange exists (a passive declaration).
#[native(blocking)]
fn exchange_exists(
    connection: Shared<Connection>,
    name: &str,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<bool, Failure> {
    let (client, name, until) = (connection.0.clone(), name.to_owned(), deadline(timeout_ms)?);
    wait(cancel, async move { client.exchange_exists(&name, until).await })
}

/// [name, ready messages, consumers]; the name is the broker's for "".
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn declare_queue(
    connection: Shared<Connection>,
    name: &str,
    durable: bool,
    exclusive: bool,
    auto_delete: bool,
    names: Vec<String>,
    kinds: Vec<i64>,
    texts: Vec<String>,
    ints: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Vec<String>, Failure> {
    let spec = QueueSpec {
        name: name.to_owned(),
        durable,
        exclusive,
        auto_delete,
        arguments: fields(names, kinds, texts, ints)?,
    };
    let (client, until) = (connection.0.clone(), deadline(timeout_ms)?);
    let info = wait(cancel, async move { client.declare_queue(spec, until).await })?;
    Ok(vec![info.name, info.messages.to_string(), info.consumers.to_string()])
}

/// [ready messages, consumers] of an existing queue; refused 404 when it does not exist.
#[native(blocking)]
fn inspect_queue(
    connection: Shared<Connection>,
    name: &str,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Vec<i64>, Failure> {
    let (client, name, until) = (connection.0.clone(), name.to_owned(), deadline(timeout_ms)?);
    let info = wait(cancel, async move { client.inspect_queue(&name, until).await })?;
    Ok(vec![i64::from(info.messages), i64::from(info.consumers)])
}

/// Binds (or with `bind` false unbinds) a queue to an exchange.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn bind_queue(
    connection: Shared<Connection>,
    bind: bool,
    queue: &str,
    exchange: &str,
    routing_key: &str,
    names: Vec<String>,
    kinds: Vec<i64>,
    texts: Vec<String>,
    ints: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let arguments = fields(names, kinds, texts, ints)?;
    let (client, until) = (connection.0.clone(), deadline(timeout_ms)?);
    let (q, e, k) = (queue.to_owned(), exchange.to_owned(), routing_key.to_owned());
    wait(cancel, async move {
        if bind {
            client.bind_queue(&q, &e, &k, arguments, until).await
        } else {
            client.unbind_queue(&q, &e, &k, arguments, until).await
        }
    })
}

/// Binds (or with `bind` false unbinds) an exchange to a source exchange.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn bind_exchange(
    connection: Shared<Connection>,
    bind: bool,
    destination: &str,
    source: &str,
    routing_key: &str,
    names: Vec<String>,
    kinds: Vec<i64>,
    texts: Vec<String>,
    ints: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let arguments = fields(names, kinds, texts, ints)?;
    let (client, until) = (connection.0.clone(), deadline(timeout_ms)?);
    let (d, s, k) = (destination.to_owned(), source.to_owned(), routing_key.to_owned());
    wait(cancel, async move {
        if bind {
            client.bind_exchange(&d, &s, &k, arguments, until).await
        } else {
            client.unbind_exchange(&d, &s, &k, arguments, until).await
        }
    })
}

/// Deletes a queue; how many messages it held.
#[native(blocking)]
fn delete_queue(
    connection: Shared<Connection>,
    name: &str,
    if_unused: bool,
    if_empty: bool,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<i64, Failure> {
    let (client, name, until) = (connection.0.clone(), name.to_owned(), deadline(timeout_ms)?);
    wait(cancel, async move { client.delete_queue(&name, if_unused, if_empty, until).await }).map(i64::from)
}

#[native(blocking)]
fn delete_exchange(
    connection: Shared<Connection>,
    name: &str,
    if_unused: bool,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let (client, name, until) = (connection.0.clone(), name.to_owned(), deadline(timeout_ms)?);
    wait(cancel, async move { client.delete_exchange(&name, if_unused, until).await })
}

/// Removes a queue's ready messages; how many.
#[native(blocking)]
fn purge_queue(connection: Shared<Connection>, name: &str, timeout_ms: i64, cancel: &Cancel) -> Result<i64, Failure> {
    let (client, name, until) = (connection.0.clone(), name.to_owned(), deadline(timeout_ms)?);
    wait(cancel, async move { client.purge_queue(&name, until).await }).map(i64::from)
}

// ---- publishing -----------------------------------------------------------------

#[native(blocking)]
fn open_publisher(connection: Shared<Connection>, timeout_ms: i64, cancel: &Cancel) -> Result<Publisher, Failure> {
    let (client, until) = (connection.0.clone(), deadline(timeout_ms)?);
    wait(cancel, async move { CorePublisher::open(client, until).await }).map(Publisher)
}

fn text_property(texts: &BTreeMap<String, String>, name: &str) -> Option<String> {
    texts.get(name).cloned()
}

/// Publishes and waits for the confirmation: ["confirmed"],
/// ["returned", code, text], ["nacked"] or ["unknown", reason]. `texts` holds
/// the text properties by name; `persistent`, `priority` and `timestamp` are
/// -1 when unset.
#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn publish(
    publisher: Shared<Publisher>,
    exchange: &str,
    routing_key: &str,
    body: Vec<u8>,
    mandatory: bool,
    texts: BTreeMap<String, String>,
    persistent: i64,
    priority: i64,
    timestamp: i64,
    names: Vec<String>,
    kinds: Vec<i64>,
    header_texts: Vec<String>,
    ints: Vec<i64>,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Vec<String>, Failure> {
    let known = [
        "content_type",
        "content_encoding",
        "correlation_id",
        "reply_to",
        "expiration",
        "message_id",
        "type",
        "user_id",
        "app_id",
    ];
    if let Some(unknown) = texts.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(invalid(&format!("unknown property {unknown}")));
    }
    let properties = Properties {
        content_type: text_property(&texts, "content_type"),
        content_encoding: text_property(&texts, "content_encoding"),
        persistent: match persistent {
            -1 => None,
            0 => Some(false),
            1 => Some(true),
            _ => return Err(invalid("persistent must be -1, 0 or 1")),
        },
        priority: match priority {
            -1 => None,
            0..=255 => Some(priority as u8),
            _ => return Err(invalid("priority must be 0..255")),
        },
        correlation_id: text_property(&texts, "correlation_id"),
        reply_to: text_property(&texts, "reply_to"),
        expiration: text_property(&texts, "expiration"),
        message_id: text_property(&texts, "message_id"),
        timestamp: match timestamp {
            -1 => None,
            0.. => Some(timestamp as u64),
            _ => return Err(invalid("timestamp must not be negative")),
        },
        kind: text_property(&texts, "type"),
        user_id: text_property(&texts, "user_id"),
        app_id: text_property(&texts, "app_id"),
        headers: fields(names, kinds, header_texts, ints)?,
        skipped_headers: 0,
    };
    let (publisher, until) = (publisher.0.clone(), deadline(timeout_ms)?);
    let (exchange, routing_key) = (exchange.to_owned(), routing_key.to_owned());
    wait(cancel, async move { publisher.publish(&exchange, &routing_key, body, &properties, mandatory, until).await })
        .map(|outcome| outcome.parts())
}

/// How many publishes were handed to the broker (never more than calls).
#[native]
fn publisher_sent(publisher: &Publisher) -> i64 {
    publisher.0.sent() as i64
}

/// Waits up to `timeout_ms` for outstanding confirmations, then closes the channel.
#[native(blocking)]
fn close_publisher(publisher: Shared<Publisher>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let (publisher, limit) = (publisher.0.clone(), millis(timeout_ms, "the close timeout")?);
    wait(cancel, async move {
        publisher.close(limit).await;
        Ok(())
    })
}

#[native(release)]
fn release_publisher(publisher: Shared<Publisher>) {
    drop(publisher);
}

// ---- consuming ------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
#[native(blocking)]
fn open_consumer(
    connection: Shared<Connection>,
    queue: &str,
    prefetch: i64,
    exclusive: bool,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<Consumer, Failure> {
    let prefetch = u16::try_from(prefetch).map_err(|_| invalid("prefetch must be 0..65535"))?;
    let (client, queue, until) = (connection.0.clone(), queue.to_owned(), deadline(timeout_ms)?);
    wait(cancel, async move { CoreConsumer::open(client, &queue, prefetch, exclusive, Vec::new(), until).await })
        .map(Consumer)
}

/// The next delivery, or none after `wait_ms`.
#[native(blocking)]
fn next(consumer: Shared<Consumer>, wait_ms: i64, cancel: &Cancel) -> Result<Option<Delivery>, Failure> {
    let (consumer, until) = (consumer.0.clone(), deadline(wait_ms)?);
    wait(cancel, async move { consumer.next(until).await }).map(|d| d.map(|d| Delivery(Arc::new(d))))
}

/// How many times the consumer subscribed (1, +1 per resubscription after a loss).
#[native]
fn consumer_subscriptions(consumer: &Consumer) -> i64 {
    consumer.0.subscriptions() as i64
}

/// Cancels the subscription and closes the channel within `timeout_ms`.
#[native(blocking)]
fn close_consumer(consumer: Shared<Consumer>, timeout_ms: i64, cancel: &Cancel) -> Result<(), Failure> {
    let (consumer, limit) = (consumer.0.clone(), millis(timeout_ms, "the close timeout")?);
    wait(cancel, async move {
        consumer.close(limit).await;
        Ok(())
    })
}

#[native(release)]
fn release_consumer(consumer: Shared<Consumer>) {
    drop(consumer);
}

// ---- deliveries -----------------------------------------------------------------

#[native]
fn delivery_body(delivery: &Delivery) -> Vec<u8> {
    delivery.0.message().body.clone()
}

/// [exchange, routing key].
#[native]
fn delivery_route(delivery: &Delivery) -> Vec<String> {
    let message = delivery.0.message();
    vec![message.exchange.clone(), message.routing_key.clone()]
}

#[native]
fn delivery_redelivered(delivery: &Delivery) -> bool {
    delivery.0.message().redelivered
}

#[native]
fn delivery_tag(delivery: &Delivery) -> i64 {
    i64::try_from(delivery.0.message().delivery_tag).unwrap_or(i64::MAX)
}

/// The text properties that are set, by name.
#[native]
fn delivery_texts(delivery: &Delivery) -> BTreeMap<String, String> {
    let p = &delivery.0.message().properties;
    [
        ("content_type", &p.content_type),
        ("content_encoding", &p.content_encoding),
        ("correlation_id", &p.correlation_id),
        ("reply_to", &p.reply_to),
        ("expiration", &p.expiration),
        ("message_id", &p.message_id),
        ("type", &p.kind),
        ("user_id", &p.user_id),
        ("app_id", &p.app_id),
    ]
    .into_iter()
    .filter_map(|(name, value)| value.clone().map(|v| (name.to_owned(), v)))
    .collect()
}

/// [persistent (-1 unset, 0, 1), priority (-1 unset), timestamp (-1 unset), skipped headers].
#[native]
fn delivery_numbers(delivery: &Delivery) -> Vec<i64> {
    let p = &delivery.0.message().properties;
    vec![
        p.persistent.map_or(-1, i64::from),
        p.priority.map_or(-1, i64::from),
        p.timestamp.and_then(|t| i64::try_from(t).ok()).unwrap_or(-1),
        p.skipped_headers as i64,
    ]
}

fn header_parts(delivery: &Delivery) -> (Vec<String>, Vec<i64>, Vec<String>, Vec<i64>) {
    let mut parts = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (name, value) in &delivery.0.message().properties.headers {
        let (kind, text, int) = match value {
            Field::Text(text) => (0, text.clone(), 0),
            Field::Int(int) => (1, String::new(), *int),
            Field::Bool(flag) => (2, String::new(), i64::from(*flag)),
        };
        parts.0.push(name.clone());
        parts.1.push(kind);
        parts.2.push(text);
        parts.3.push(int);
    }
    parts
}

#[native]
fn delivery_header_names(delivery: &Delivery) -> Vec<String> {
    header_parts(delivery).0
}

#[native]
fn delivery_header_kinds(delivery: &Delivery) -> Vec<i64> {
    header_parts(delivery).1
}

#[native]
fn delivery_header_texts(delivery: &Delivery) -> Vec<String> {
    header_parts(delivery).2
}

#[native]
fn delivery_header_ints(delivery: &Delivery) -> Vec<i64> {
    header_parts(delivery).3
}

/// Whether the delivery's channel is gone (the broker requeues it by itself).
#[native]
fn delivery_stale(delivery: &Delivery) -> bool {
    delivery.0.stale()
}

/// Whether it was acknowledged, rejected or requeued.
#[native]
fn delivery_settled(delivery: &Delivery) -> bool {
    delivery.0.settled()
}

/// Settles the delivery: 0 ack, 1 nack, 2 reject; `requeue` for nack and reject.
#[native(blocking)]
fn settle(
    delivery: Shared<Delivery>,
    how: i64,
    requeue: bool,
    timeout_ms: i64,
    cancel: &Cancel,
) -> Result<(), Failure> {
    let (delivery, until) = (delivery.0.clone(), deadline(timeout_ms)?);
    if !(0..=2).contains(&how) {
        return Err(invalid("unknown settlement"));
    }
    wait(cancel, async move {
        match how {
            0 => delivery.ack(until).await,
            1 => delivery.nack(requeue, until).await,
            _ => delivery.reject(requeue, until).await,
        }
    })
}

/// Releases the handle; an unsettled delivery is requeued.
#[native(release)]
fn release_delivery(delivery: Shared<Delivery>) {
    drop(delivery);
}

extension!(
    "rabbitmq/native",
    [
        connect, close, connected, recoveries, release_connection, declare_exchange, exchange_exists, declare_queue,
        inspect_queue, bind_queue, bind_exchange, delete_queue, delete_exchange, purge_queue, open_publisher, publish,
        publisher_sent, close_publisher, release_publisher, open_consumer, next, consumer_subscriptions, close_consumer,
        release_consumer, delivery_body, delivery_route, delivery_redelivered, delivery_tag, delivery_texts,
        delivery_numbers, delivery_header_names, delivery_header_kinds, delivery_header_texts, delivery_header_ints,
        delivery_stale, delivery_settled, settle, release_delivery
    ],
    states: [Connection, Publisher, Consumer, Delivery]
);
