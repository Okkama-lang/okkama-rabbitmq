//! Integration tests against a real broker (scripts/rabbitmq-up.sh).
//!
//! Settings: RABBITMQ_TEST_HOST (127.0.0.1), RABBITMQ_TEST_PORT (35672),
//! RABBITMQ_TEST_TLS_PORT (35671), RABBITMQ_TEST_PASSWORD, RABBITMQ_TEST_CERTS
//! (.test/certs) and RABBITMQ_TEST_CONTAINER (okkama-rabbitmq-test, for
//! rabbitmqctl and restarts). Without a broker the tests pass vacuously,
//! unless RABBITMQ_TEST_REQUIRED=1. Tests that break connections or restart
//! the broker take an exclusive lock; the others share it.
use rabbitmq_core::{
    Client, Config, Consumer, Delivery, Error, ExchangeSpec, Field, Properties, Published, Publisher, QueueSpec, Tls,
    block_on, runtime,
};
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::Instant;

static DISRUPTION: RwLock<()> = RwLock::new(());
static COUNTER: AtomicU64 = AtomicU64::new(0);

fn setting(name: &str, default: &str) -> String {
    std::env::var(name).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_owned())
}

fn host() -> String {
    setting("RABBITMQ_TEST_HOST", "127.0.0.1")
}

fn port() -> u16 {
    setting("RABBITMQ_TEST_PORT", "35672").parse().unwrap()
}

fn tls_port() -> u16 {
    setting("RABBITMQ_TEST_TLS_PORT", "35671").parse().unwrap()
}

fn password() -> String {
    setting("RABBITMQ_TEST_PASSWORD", "okkama-test-only")
}

fn certs() -> PathBuf {
    std::env::var("RABBITMQ_TEST_CERTS")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.test/certs"))
}

fn container() -> String {
    setting("RABBITMQ_TEST_CONTAINER", "okkama-rabbitmq-test")
}

fn config() -> Config {
    let mut config = Config::new(&host(), "okkama", &password());
    config.port = port();
    config.virtual_host = "okkama".into();
    config.recovery.first_delay = Duration::from_millis(50);
    config.recovery.max_delay = Duration::from_millis(500);
    config
}

fn available() -> bool {
    let up = std::net::TcpStream::connect_timeout(
        &format!("{}:{}", host(), port()).parse().unwrap(),
        Duration::from_secs(1),
    )
    .is_ok();
    if !up && std::env::var("RABBITMQ_TEST_REQUIRED").as_deref() == Ok("1") {
        panic!("RABBITMQ_TEST_REQUIRED=1 but no broker on {}:{}", host(), port());
    }
    up
}

fn after(seconds: f64) -> Instant {
    Instant::now() + Duration::from_secs_f64(seconds)
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}-{}", std::process::id(), COUNTER.fetch_add(1, Ordering::SeqCst))
}

fn ctl(args: &[&str]) {
    let output = Command::new("docker")
        .args(["exec", "-u", "rabbitmq", &container(), "rabbitmqctl", "-q"])
        .args(args)
        .output()
        .expect("docker");
    assert!(output.status.success(), "rabbitmqctl {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

/// Closes every client connection on the broker (a network failure as the client sees it).
fn drop_connections() {
    ctl(&["close_all_connections", "--global", "okkama live test"]);
}

fn run<T: Send + 'static>(
    future: impl std::future::Future<Output = Result<T, Error>> + Send + 'static,
) -> Result<T, Error> {
    block_on(future, &|| false)
}

fn connect() -> Arc<Client> {
    run(Client::connect(config())).expect("connect")
}

fn queue(client: &Arc<Client>, spec: QueueSpec) -> String {
    let client = client.clone();
    run(async move { client.declare_queue(spec, after(5.0)).await }).expect("declare queue").name
}

/// A durable classic queue that the broker deletes after ten idle minutes.
/// (RabbitMQ 4 refuses transient non-exclusive queues: 541 INTERNAL_ERROR.)
fn durable(name: &str) -> QueueSpec {
    QueueSpec {
        name: name.into(),
        durable: true,
        exclusive: false,
        auto_delete: false,
        arguments: vec![("x-expires".into(), Field::Int(600_000))],
    }
}

/// A connection-scoped queue: gone with the connection, declared again by recovery.
fn exclusive(name: &str) -> QueueSpec {
    QueueSpec { name: name.into(), durable: false, exclusive: true, auto_delete: false, arguments: Vec::new() }
}

fn exchange(name: &str, kind: &str, durable: bool) -> ExchangeSpec {
    ExchangeSpec {
        name: name.into(),
        kind: kind.into(),
        durable,
        auto_delete: false,
        internal: false,
        arguments: Vec::new(),
    }
}

fn publisher(client: &Arc<Client>) -> Arc<Publisher> {
    let client = client.clone();
    run(async move { Publisher::open(client, after(5.0)).await }).expect("publisher")
}

fn publish(publisher: &Arc<Publisher>, exchange: &str, key: &str, body: &str, properties: Properties) -> Published {
    publish_mandatory(publisher, exchange, key, body, properties, false)
}

fn publish_mandatory(
    publisher: &Arc<Publisher>,
    exchange: &str,
    key: &str,
    body: &str,
    properties: Properties,
    mandatory: bool,
) -> Published {
    let (p, e, k, b) = (publisher.clone(), exchange.to_owned(), key.to_owned(), body.as_bytes().to_vec());
    run(async move { p.publish(&e, &k, b, &properties, mandatory, after(5.0)).await }).expect("publish")
}

fn consumer(client: &Arc<Client>, queue: &str, prefetch: u16) -> Arc<Consumer> {
    let (c, q) = (client.clone(), queue.to_owned());
    run(async move { Consumer::open(c, &q, prefetch, false, Vec::new(), after(5.0)).await }).expect("consumer")
}

fn next(consumer: &Arc<Consumer>, wait: f64) -> Option<Delivery> {
    let c = consumer.clone();
    run(async move { c.next(after(wait)).await }).expect("next")
}

fn settle(delivery: &Arc<Delivery>, how: &str) -> Result<(), Error> {
    let (d, how) = (delivery.clone(), how.to_owned());
    run(async move {
        match how.as_str() {
            "ack" => d.ack(after(5.0)).await,
            "requeue" => d.nack(true, after(5.0)).await,
            "drop" => d.reject(false, after(5.0)).await,
            _ => unreachable!(),
        }
    })
}

fn count(client: &Arc<Client>, name: &str) -> u32 {
    let (c, n) = (client.clone(), name.to_owned());
    run(async move { c.inspect_queue(&n, after(5.0)).await }).expect("inspect").messages
}

fn body(delivery: &Delivery) -> String {
    String::from_utf8(delivery.message().body.clone()).unwrap()
}

/// Waits until a queue holds `expected` ready messages (counts lag a little).
fn wait_count(client: &Arc<Client>, name: &str, expected: u32) -> u32 {
    let started = std::time::Instant::now();
    loop {
        let now = count(client, name);
        if now == expected || started.elapsed() > Duration::from_secs(5) {
            return now;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn topology_declare_bind_route_unbind_delete() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let x = unique("topo-x");
    let q = unique("topo-q");
    let c = client.clone();
    let spec = exchange(&x, "topic", false);
    run(async move { c.declare_exchange(spec, after(5.0)).await }).unwrap();
    queue(&client, durable(&q));
    let (c, q2, x2) = (client.clone(), q.clone(), x.clone());
    run(async move { c.bind_queue(&q2, &x2, "orders.*", Vec::new(), after(5.0)).await }).unwrap();
    let p = publisher(&client);
    assert_eq!(publish(&p, &x, "orders.created", "a", Properties::default()), Published::Confirmed);
    assert_eq!(publish(&p, &x, "invoices.created", "b", Properties::default()), Published::Confirmed);
    assert_eq!(wait_count(&client, &q, 1), 1, "only the matching key is routed");

    let (c, q2, x2) = (client.clone(), q.clone(), x.clone());
    run(async move { c.unbind_queue(&q2, &x2, "orders.*", Vec::new(), after(5.0)).await }).unwrap();
    assert_eq!(publish(&p, &x, "orders.created", "c", Properties::default()), Published::Confirmed);
    assert_eq!(wait_count(&client, &q, 1), 1, "unbound: nothing more routed");

    let (c, q2) = (client.clone(), q.clone());
    assert_eq!(run(async move { c.purge_queue(&q2, after(5.0)).await }).unwrap(), 1);
    let (c, x2) = (client.clone(), x.clone());
    assert!(run(async move { c.exchange_exists(&x2, after(5.0)).await }).unwrap());
    let (c, q2) = (client.clone(), q.clone());
    assert_eq!(run(async move { c.delete_queue(&q2, false, false, after(5.0)).await }).unwrap(), 0);
    let (c, x2) = (client.clone(), x.clone());
    run(async move { c.delete_exchange(&x2, false, after(5.0)).await }).unwrap();
    let (c, x2) = (client.clone(), x.clone());
    assert!(!run(async move { c.exchange_exists(&x2, after(5.0)).await }).unwrap());
    let (c, q2) = (client.clone(), q.clone());
    let missing = run(async move { c.inspect_queue(&q2, after(5.0)).await });
    assert_eq!(missing.unwrap_err().reply_code(), Some(404));
    assert_eq!(client.recorded(), 0, "deleted entities are forgotten");
}

#[test]
fn an_inequivalent_redeclaration_is_refused_and_the_next_operation_works() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = unique("inequivalent");
    queue(&client, durable(&q));
    let mut other = durable(&q);
    other.arguments.push(("x-max-length".into(), Field::Int(3)));
    let c = client.clone();
    let refused = run(async move { c.declare_queue(other, after(5.0)).await }).unwrap_err();
    assert_eq!(refused.reply_code(), Some(406), "{refused:?}");
    assert!(refused.message().contains("PRECONDITION_FAILED"), "{}", refused.message());
    assert_eq!(count(&client, &q), 0, "a fresh admin channel replaces the closed one");
    let (c, q2) = (client.clone(), q.clone());
    run(async move { c.delete_queue(&q2, false, false, after(5.0)).await }).unwrap();
}

#[test]
fn publish_confirm_consume_ack_with_properties() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("confirm")));
    let p = publisher(&client);
    let properties = Properties {
        content_type: Some("text/plain".into()),
        persistent: Some(true),
        priority: Some(3),
        correlation_id: Some("corr-1".into()),
        reply_to: Some("replies".into()),
        message_id: Some("m-1".into()),
        timestamp: Some(1_700_000_000),
        kind: Some("greeting".into()),
        app_id: Some("live-test".into()),
        headers: vec![
            ("tenant".into(), Field::Text("eu".into())),
            ("attempt".into(), Field::Int(2)),
            ("urgent".into(), Field::Bool(false)),
        ],
        ..Properties::default()
    };
    assert_eq!(publish(&p, "", &q, "hello", properties), Published::Confirmed);
    let c = consumer(&client, &q, 10);
    let delivery = Arc::new(next(&c, 5.0).expect("a delivery"));
    let message = delivery.message();
    assert_eq!(body(&delivery), "hello");
    assert_eq!(message.exchange, "");
    assert_eq!(message.routing_key, q);
    assert!(!message.redelivered);
    assert_eq!(message.properties.content_type.as_deref(), Some("text/plain"));
    assert_eq!(message.properties.persistent, Some(true));
    assert_eq!(message.properties.priority, Some(3));
    assert_eq!(message.properties.correlation_id.as_deref(), Some("corr-1"));
    assert_eq!(message.properties.message_id.as_deref(), Some("m-1"));
    assert_eq!(message.properties.timestamp, Some(1_700_000_000));
    assert_eq!(message.properties.kind.as_deref(), Some("greeting"));
    assert!(message.properties.headers.contains(&("attempt".into(), Field::Int(2))));
    assert!(message.properties.headers.contains(&("tenant".into(), Field::Text("eu".into()))));
    settle(&delivery, "ack").unwrap();
    assert!(matches!(settle(&delivery, "ack"), Err(Error::AlreadySettled)));
    run({
        let c = c.clone();
        async move {
            c.close(Duration::from_secs(2)).await;
            Ok(())
        }
    })
    .unwrap();
    assert_eq!(wait_count(&client, &q, 0), 0, "acknowledged: not requeued on close");
}

#[test]
fn mandatory_unroutable_publishes_are_returned() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let x = unique("unroutable");
    let c = client.clone();
    let spec = exchange(&x, "direct", false);
    run(async move { c.declare_exchange(spec, after(5.0)).await }).unwrap();
    let p = publisher(&client);
    match publish_mandatory(&p, &x, "nowhere", "lost", Properties::default(), true) {
        Published::Returned { code, text } => {
            assert_eq!(code, 312);
            assert_eq!(text, "NO_ROUTE");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(publish(&p, &x, "nowhere", "dropped", Properties::default()), Published::Confirmed, "not mandatory");
    let (c, x2) = (client.clone(), x.clone());
    run(async move { c.delete_exchange(&x2, false, after(5.0)).await }).unwrap();
}

#[test]
fn a_full_reject_publish_queue_nacks() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let mut spec = durable(&unique("overflow"));
    spec.arguments.push(("x-max-length".into(), Field::Int(1)));
    spec.arguments.push(("x-overflow".into(), Field::Text("reject-publish".into())));
    let q = queue(&client, spec);
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "first", Properties::default()), Published::Confirmed);
    assert_eq!(publish(&p, "", &q, "second", Properties::default()), Published::Nacked);
    assert_eq!(count(&client, &q), 1);
}

#[test]
fn a_publish_to_a_missing_exchange_is_unknown_and_the_publisher_goes_on() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("after-missing")));
    let p = publisher(&client);
    match publish(&p, &unique("no-such-exchange"), "k", "x", Properties::default()) {
        Published::Unknown(reason) => assert!(reason.contains("404"), "{reason}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(publish(&p, "", &q, "fine", Properties::default()), Published::Confirmed);
    assert_eq!(p.channels(), 2, "the closed channel was replaced");
}

#[test]
fn prefetch_limits_unacknowledged_deliveries() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("prefetch")));
    let p = publisher(&client);
    for i in 0..5 {
        assert_eq!(publish(&p, "", &q, &format!("m{i}"), Properties::default()), Published::Confirmed);
    }
    let c = consumer(&client, &q, 2);
    let first = Arc::new(next(&c, 5.0).unwrap());
    let second = Arc::new(next(&c, 5.0).unwrap());
    assert!(next(&c, 0.3).is_none(), "a third delivery waits for an acknowledgement");
    settle(&first, "ack").unwrap();
    let third = Arc::new(next(&c, 5.0).expect("the window moved"));
    assert_eq!([body(&first), body(&second), body(&third)], ["m0", "m1", "m2"]);
    settle(&second, "ack").unwrap();
    settle(&third, "ack").unwrap();
}

#[test]
fn nack_requeues_with_the_redelivered_flag_and_reject_drops() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("requeue")));
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "again", Properties::default()), Published::Confirmed);
    let c = consumer(&client, &q, 1);
    let first = Arc::new(next(&c, 5.0).unwrap());
    assert!(!first.message().redelivered);
    settle(&first, "requeue").unwrap();
    let second = Arc::new(next(&c, 5.0).unwrap());
    assert_eq!(body(&second), "again");
    assert!(second.message().redelivered);
    settle(&second, "drop").unwrap();
    assert!(next(&c, 0.3).is_none());
    assert_eq!(count(&client, &q), 0);
}

#[test]
fn a_dropped_unsettled_delivery_is_requeued() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("dropped")));
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "forgotten", Properties::default()), Published::Confirmed);
    let c = consumer(&client, &q, 1);
    drop(next(&c, 5.0).unwrap());
    let again = Arc::new(next(&c, 5.0).expect("requeued"));
    assert!(again.message().redelivered);
    settle(&again, "ack").unwrap();
}

#[test]
fn concurrent_publishers_and_one_consumer() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("concurrent")));
    let p = publisher(&client);
    std::thread::scope(|scope| {
        for t in 0..4 {
            let (p, q) = (p.clone(), q.clone());
            scope.spawn(move || {
                for i in 0..50 {
                    assert_eq!(publish(&p, "", &q, &format!("{t}-{i}"), Properties::default()), Published::Confirmed);
                }
            });
        }
    });
    assert_eq!(p.sent(), 200);
    let c = consumer(&client, &q, 50);
    let mut seen = std::collections::BTreeSet::new();
    while let Some(delivery) = next(&c, 2.0) {
        let delivery = Arc::new(delivery);
        assert!(seen.insert(body(&delivery)), "no duplicates");
        settle(&delivery, "ack").unwrap();
    }
    assert_eq!(seen.len(), 200);
}

#[test]
fn cancelling_a_waiting_consumer_releases_it_and_loses_nothing() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("cancel")));
    let c = consumer(&client, &q, 1);
    let flag = AtomicBool::new(false);
    let started = std::time::Instant::now();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(100));
            flag.store(true, Ordering::SeqCst);
        });
        let waiting = c.clone();
        let result = block_on(async move { waiting.next(after(10.0)).await }, &|| flag.load(Ordering::SeqCst));
        assert!(matches!(result, Err(Error::Cancelled)));
    });
    assert!(started.elapsed() < Duration::from_millis(600), "released in {:?}", started.elapsed());
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "after", Properties::default()), Published::Confirmed);
    let delivery = Arc::new(next(&c, 5.0).expect("the consumer still works"));
    assert_eq!(body(&delivery), "after");
    settle(&delivery, "ack").unwrap();
}

#[test]
fn a_deadline_on_a_blocked_broker_is_unknown_and_never_resent() {
    let _exclusive = DISRUPTION.write().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("blocked")));
    let p = publisher(&client);
    for i in 0..3 {
        assert_eq!(publish(&p, "", &q, &format!("before-{i}"), Properties::default()), Published::Confirmed);
    }
    // A memory alarm: the broker stops reading from publishing connections.
    ctl(&["set_vm_memory_high_watermark", "0"]);
    let blocked = {
        let (p, q) = (p.clone(), q.clone());
        run(async move { p.publish("", &q, b"in-doubt".to_vec(), &Properties::default(), false, after(1.0)).await })
            .unwrap()
    };
    ctl(&["set_vm_memory_high_watermark", "0.6"]);
    assert!(matches!(blocked, Published::Unknown(_)), "{blocked:?}");
    // The in-doubt message went out once; the broker takes it after the
    // alarm. It is never sent a second time.
    let after_alarm = wait_count(&client, &q, 4);
    assert_eq!(after_alarm, 4, "the in-doubt publish took effect exactly once");
    assert_eq!(p.sent(), 4);
    assert_eq!(publish(&p, "", &q, "after", Properties::default()), Published::Confirmed);
    assert_eq!(wait_count(&client, &q, 5), 5);
}

#[test]
fn a_lost_connection_leaves_in_flight_publishes_unknown_recovers_and_replays_nothing() {
    let _exclusive = DISRUPTION.write().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("no-replay")));
    let p = publisher(&client);
    for i in 0..3 {
        assert_eq!(publish(&p, "", &q, &format!("confirmed-{i}"), Properties::default()), Published::Confirmed);
    }
    ctl(&["set_vm_memory_high_watermark", "0"]);
    let in_doubt = {
        let (p, q) = (p.clone(), q.clone());
        std::thread::spawn(move || {
            run(
                async move { p.publish("", &q, b"in-doubt".to_vec(), &Properties::default(), false, after(10.0)).await },
            )
        })
    };
    std::thread::sleep(Duration::from_millis(300));
    drop_connections();
    let outcome = in_doubt.join().unwrap().unwrap();
    ctl(&["set_vm_memory_high_watermark", "0.6"]);
    assert!(matches!(outcome, Published::Unknown(_)), "{outcome:?}");
    eprintln!("in-doubt publish: {outcome:?}");
    // The next operation recovers; nothing is re-sent on the way.
    assert_eq!(publish(&p, "", &q, "after-recovery", Properties::default()), Published::Confirmed);
    assert!(client.recoveries() >= 1);
    assert_eq!(p.sent(), 5, "three confirmed, one in doubt, one after recovery: no replay");
    let c = consumer(&client, &q, 100);
    let mut bodies = Vec::new();
    while let Some(delivery) = next(&c, 1.0) {
        let delivery = Arc::new(delivery);
        bodies.push(body(&delivery));
        settle(&delivery, "ack").unwrap();
    }
    let in_doubt_copies = bodies.iter().filter(|b| *b == "in-doubt").count();
    assert!(in_doubt_copies <= 1, "{bodies:?}");
    assert_eq!(bodies.len(), 4 + in_doubt_copies, "{bodies:?}");
    let (c, q2) = (client.clone(), q.clone());
    run(async move { c.delete_queue(&q2, false, false, after(5.0)).await }).unwrap();
}

#[test]
fn deliveries_of_a_lost_channel_are_stale_and_come_back_redelivered() {
    let _exclusive = DISRUPTION.write().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("stale")));
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "held", Properties::default()), Published::Confirmed);
    let c = consumer(&client, &q, 1);
    let held = Arc::new(next(&c, 5.0).unwrap());
    drop_connections();
    std::thread::sleep(Duration::from_millis(200));
    let stale = settle(&held, "ack");
    assert!(matches!(stale, Err(Error::StaleDelivery)), "{stale:?}");
    let again = Arc::new(next(&c, 10.0).expect("redelivered after recovery"));
    assert_eq!(body(&again), "held");
    assert!(again.message().redelivered);
    settle(&again, "ack").unwrap();
    assert_eq!(c.subscriptions(), 2);
    assert!(client.recoveries() >= 1);
    let (c, q2) = (client.clone(), q.clone());
    run(async move { c.delete_queue(&q2, false, false, after(5.0)).await }).unwrap();
}

#[test]
fn without_recovery_a_lost_connection_is_unavailable() {
    let _exclusive = DISRUPTION.write().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let mut settings = config();
    settings.recovery.enabled = false;
    let client = run(Client::connect(settings)).unwrap();
    let q = queue(&client, durable(&unique("no-recovery")));
    drop_connections();
    std::thread::sleep(Duration::from_millis(200));
    let (c, q2) = (client.clone(), q.clone());
    let error = run(async move { c.inspect_queue(&q2, after(2.0)).await }).unwrap_err();
    assert!(matches!(error, Error::Unavailable(_)), "{error:?}");
    let cleanup = connect();
    let (c, q2) = (cleanup.clone(), q.clone());
    run(async move { c.delete_queue(&q2, false, false, after(5.0)).await }).unwrap();
}

#[test]
fn a_broker_restart_is_recovered_with_topology_and_exact_counts() {
    let _exclusive = DISRUPTION.write().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let kept = queue(&client, durable(&unique("restart-durable")));
    // Transient topology vanishes with the restart; recovery declares it again.
    let x = unique("restart-x");
    let c = client.clone();
    let spec = exchange(&x, "direct", false);
    run(async move { c.declare_exchange(spec, after(5.0)).await }).unwrap();
    let temporary = queue(&client, exclusive(&unique("restart-exclusive")));
    let (c, t, x2) = (client.clone(), temporary.clone(), x.clone());
    run(async move { c.bind_queue(&t, &x2, "k", Vec::new(), after(5.0)).await }).unwrap();
    let p = publisher(&client);
    let persistent = Properties { persistent: Some(true), ..Properties::default() };
    for i in 0..5 {
        assert_eq!(publish(&p, "", &kept, &format!("kept-{i}"), persistent.clone()), Published::Confirmed);
    }
    let started = std::time::Instant::now();
    let restart = Command::new("docker").args(["restart", &container()]).output().expect("docker restart");
    assert!(restart.status.success());
    // Wait for the broker; the client recovers on its next operation.
    let c = client.clone();
    let durable_name = kept.clone();
    let messages = run(async move { c.inspect_queue(&durable_name, after(90.0)).await.map(|info| info.messages) });
    let messages = match messages {
        Ok(m) => m,
        Err(Error::Unavailable(_)) => count(&client, &kept),
        Err(other) => panic!("{other:?}"),
    };
    eprintln!("broker restart recovered in {:?}", started.elapsed());
    assert_eq!(messages, 5, "every confirmed persistent message survived, none duplicated");
    assert!(client.recoveries() >= 1);
    assert_eq!(publish(&p, &x, "k", "routed-after-restart", Properties::default()), Published::Confirmed);
    assert_eq!(wait_count(&client, &temporary, 1), 1, "the transient exchange, queue and binding were restored");
    assert_eq!(p.sent(), 6);
    let (c, d) = (client.clone(), kept.clone());
    run(async move { c.delete_queue(&d, false, false, after(5.0)).await }).unwrap();
}

#[test]
fn verified_tls_and_external_authentication() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let mut settings = config();
    settings.port = tls_port();
    settings.host = "localhost".into();
    settings.tls = Some(Tls { authority: Some(certs().join("ca.pem")), client_identity: None });
    let client = run(Client::connect(settings.clone())).expect("TLS with the test CA");
    let q = queue(&client, durable(&unique("tls")));
    let p = publisher(&client);
    assert_eq!(publish(&p, "", &q, "secure", Properties::default()), Published::Confirmed);

    let mut wrong_ca = settings.clone();
    wrong_ca.tls = Some(Tls { authority: Some(certs().join("other-ca.pem")), client_identity: None });
    let error = run(Client::connect(wrong_ca)).unwrap_err();
    assert!(matches!(error, Error::Tls(_)), "{error:?}");

    let mut external = settings.clone();
    external.user = String::new();
    external.password = String::new();
    external.external_auth = true;
    external.tls = Some(Tls {
        authority: Some(certs().join("ca.pem")),
        client_identity: Some((certs().join("client-cert.pem"), certs().join("client-key.pem"))),
    });
    let client = run(Client::connect(external)).expect("EXTERNAL with the client certificate");
    assert_eq!(count(&client, &q), 1);
}

#[test]
fn credentials_and_permissions_are_refused_without_leaking_secrets() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let mut wrong = config();
    wrong.password = "wrong-secret-test-only".into();
    let error = run(Client::connect(wrong)).unwrap_err();
    assert!(matches!(error, Error::Auth(_)), "{error:?}");
    assert!(!error.message().contains("wrong-secret"), "{}", error.message());

    let mut vhost = config();
    vhost.virtual_host = "no-such-vhost".into();
    let error = run(Client::connect(vhost)).unwrap_err();
    assert!(matches!(error, Error::Auth(_)), "{error:?}");

    let mut reader = config();
    reader.user = "okkama_reader".into();
    reader.password = "reader-test-only".into();
    let client = run(Client::connect(reader)).unwrap();
    let c = client.clone();
    let refused = run(async move { c.declare_queue(durable("reader-may-not"), after(5.0)).await }).unwrap_err();
    assert_eq!(refused.reply_code(), Some(403), "{refused:?}");

    let mut refused_port = config();
    refused_port.port = 1;
    assert!(matches!(run(Client::connect(refused_port)).unwrap_err(), Error::ConnectFailed(_)));
}

#[test]
fn close_is_bounded_and_later_calls_fail_closed() {
    let _shared = DISRUPTION.read().unwrap_or_else(|p| p.into_inner());
    if !available() {
        return;
    }
    let client = connect();
    let q = queue(&client, durable(&unique("close")));
    let p = publisher(&client);
    let c = client.clone();
    let started = std::time::Instant::now();
    runtime().block_on(async move { c.close(Duration::from_secs(2)).await }).unwrap();
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(!client.connected());
    let (p2, q2) = (p.clone(), q.clone());
    let error = run(async move { p2.publish("", &q2, b"x".to_vec(), &Properties::default(), false, after(2.0)).await });
    assert!(matches!(error, Err(Error::Closed)), "{error:?}");
}
