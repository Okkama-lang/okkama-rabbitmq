# okkama-rabbitmq

A RabbitMQ (AMQP 0-9-1) client for [Okkama](https://github.com/Okkama-lang/okkama). It is a
Blade package. The Okkama module in `src/` wraps a native extension (C ABI 1, built with the
Okkama Rust SDK) over the Rust client [lapin](https://crates.io/crates/lapin).

It covers topology (exchanges, queues, bindings), publishing with publisher confirms,
mandatory returns and unknown outcomes, consumers with a prefetch limit and manual
`ack`/`nack`/`reject`, redelivery, recovery after a lost connection, TLS and deadlines. A publish
that may already have reached the broker is **never sent again** by the package.

Status: 0.1.0, work in progress on branch `work/rabbitmq-package`. CI:
[Actions](https://github.com/Okkama-lang/okkama-rabbitmq/actions/workflows/ci.yml). Read
[What CI can and cannot check](#what-ci-can-and-cannot-check) first. Building the native library
needs the unpublished Rust SDK, so CI cannot run those jobs yet.

## Requirements and compatibility

| Component | Version | Notes |
|---|---|---|
| Okkama / Blade | 0.7.2 (release archives) | Native extensions need ABI 1, which loads on Unix only. Verified end to end on macOS arm64. On Linux x86_64, see [docs/verification.md](docs/verification.md). |
| Native ABI | 1 (`OKKAMA_EXT_ABI`) | Matched exactly by the host. |
| Okkama Rust SDK | `okkama-ext` 0.1.0 with blocking cancellation (Okkama #1238, #1257) | **Not published** yet (no crates.io release, not in a public repository). See [Installation](#installation). |
| Rust | 1.97 or newer, edition 2024 | Blade runs `cargo build --release --locked`. |
| RabbitMQ | 4.4 (tested 4.4.1) | Classic queues; quorum queues through arguments. RabbitMQ 4 refuses transient non-exclusive queues. |
| Client | lapin 4.13.0, rustls 0.23 with ring | No OpenSSL. lapin's own automatic recovery is not used. |

## Installation

The SDK is not on crates.io yet. The package's `native/Cargo.toml` asks for it as it will be
published (`okkama-ext = "0.1.0"`) and ships no SDK code. Until it is published, the
*application* tells Cargo where an SDK copy is. Steps from a clean checkout:

1. Install Okkama 0.7.2 from the [release page](https://github.com/Okkama-lang/okkama/releases/tag/v0.7.2).
   Check the `.sha256`, then run `./install.sh --prefix DIR` and put `DIR/bin` on `PATH`.
   `scripts/install-okkama.sh DIR` does both.
2. Get an SDK copy: the crates `okkama-ext`, `okkama-ext-macros` and `okkama-ext-abi` of
   Okkama's `okkama-rs/crates` at `31325422a` (the SDK under MIT OR Apache-2.0, #1238, with
   #1257; Okkama PR #1342) or later, for example
   `git archive 31325422a okkama-rs/crates/okkama-ext okkama-rs/crates/okkama-ext-macros okkama-rs/crates/okkama-ext-abi`.
   From that revision on their `Cargo.toml` files state `edition`, `rust-version` and
   `license = "MIT OR Apache-2.0"` themselves, so a standalone copy builds as it is (older
   revisions inherit them from the Okkama workspace and are GPL-3.0-only). To build from the
   `.crate` files a release would publish instead, run `python3 tools/sdk/check.py OUT --commit
   31325422a` in that Okkama checkout, check the sha256 of `OUT/pkg/crates/*.crate`
   (`okkama-ext-abi-0.1.0.crate` `c533945a0625fbe190828c546fcd93926c19a720cbaece9ae8633aafdd38da04`,
   `okkama-ext-macros-0.1.0.crate` `b1371e19eeb31fb8c5aaf4041851a30177547e755dd6796b9afdad059e141f2b`,
   `okkama-ext-0.1.0.crate` `033bca715b17d61834896c485557afe2df77c81c0700fd43a541d7c9f2c2c4ff`),
   unpack the three and patch all three in step 3, not only `okkama-ext`.
3. In your project, depend on this package with a pinned version, allow its native code, and
   point Cargo at the SDK:

   ```toml
   # blade.toml
   [dependencies]
   rabbitmq = { path = "../okkama-rabbitmq", version = "0.1.0" }   # or a git URL once tagged

   [native]
   allow = ["rabbitmq"]
   ```

   ```toml
   # .cargo/config.toml in the project root (keep it out of version control)
   [patch.crates-io]
   okkama-ext = { path = "/ABSOLUTE/PATH/TO/SDK/okkama-ext" }
   ```

4. `blade sync` copies the package into `pkg/rabbitmq`, records it in `blade.lock` and runs no
   Cargo. `blade build` builds the library into `target/native/rabbitmq` (about a minute the
   first time) and the program. `blade run` passes the library to `okkama exec --ext`.

`scripts/consumer-smoke.sh` does all of this in a fresh directory, from `git archive HEAD`.

## Quickstart

This program declares a topic exchange and a private queue, publishes one message and waits for
the broker's confirmation, then consumes and acknowledges it. It reads `RABBITMQ_HOST`,
`RABBITMQ_PORT`, `RABBITMQ_VHOST`, `RABBITMQ_USER` and `RABBITMQ_PASSWORD`, and prints
`confirmed`, then `order 42 via order.created`. `scripts/readme-examples.sh` extracts it from
this README. CI compiles it in an independent Blade project, and `scripts/consumer-smoke.sh`
builds and runs it against the test broker, where the SDK is available (see below).

<!-- example: quickstart -->
```okkama
module app;

import "pkg/rabbitmq/src/rabbitmq" take RabbitOptions, Published, MessageProperties, RabbitError;
import "crypto/secret" take SecretBytes;
import "os/environment" take Environment;
import "time/duration" take Duration;
import "io/stdout" take Stdout;

async main() is int {
    let env = Environment();
    let connection = await RabbitOptions(
        host: env.maybe("RABBITMQ_HOST").text() else "127.0.0.1",
        port: env.maybe("RABBITMQ_PORT").int() else 5672,
        virtual_host: env.maybe("RABBITMQ_VHOST").text() else "/",
        user: env.text("RABBITMQ_USER"),
        password: SecretBytes(env.text("RABBITMQ_PASSWORD"))
    ).connect();
    defer connection.close();

    // Topology. Declarations are idempotent; this queue is private to the
    // connection, named by the broker and gone when the connection closes.
    await connection.declare_exchange(name: "shop", kind: "topic");
    let queue = await connection.declare_queue(name: "", durable: false, exclusive: true);
    await connection.bind_queue(queue: queue.name(), exchange: "shop", routing_key: "order.*");

    // Publish and wait for the confirmation. mandatory: an unroutable
    // message comes back as Published.returned instead of vanishing.
    let publisher = await connection.publisher();
    let outcome = await publisher.publish(
        exchange: "shop",
        routing_key: "order.created",
        body: "order 42",
        properties: MessageProperties(content_type: "text/plain", persistent: true),
        mandatory: true
    );
    let said = match outcome {
        case Published.confirmed: "confirmed";
        case Published.returned(code, text): "returned: " + code.string() + " " + text;
        case Published.nacked: "refused by the broker";
        // It may or may not be in the queue; the package never resends it.
        case Published.unknown(reason): "in doubt: " + reason;
    };
    Stdout().writeln(said);

    // Consume with manual acknowledgement, at most 10 unacknowledged at a time.
    let consumer = await connection.consumer(queue: queue.name(), prefetch: 10);
    let received = await consumer.next(Duration(seconds: 5.rat()));
    let delivery = received else throw RabbitError.failed("app", "nothing within 5 s");
    Stdout().writeln(delivery.text() + " via " + delivery.routing_key());
    await delivery.ack();
    0;
}
```

TLS with a verified certificate, and a deadline on a consumer (prints `timed out`):

<!-- example: tls-deadline -->
```okkama
module app;

import "pkg/rabbitmq/src/rabbitmq" take RabbitOptions, RabbitDelivery;
import "crypto/secret" take SecretBytes;
import "os/environment" take Environment;
import "async/timeout" take Within, TimedOut;
import "time/clock" take SystemClock;
import "time/duration" take Duration;
import "io/stdout" take Stdout;

async main() is int {
    let env = Environment();
    // The broker's chain and host name are verified against RABBITMQ_CA
    // (and the bundled Mozilla roots). There is no switch to skip that.
    let connection = await RabbitOptions(
        host: env.maybe("RABBITMQ_TLS_HOST").text() else "localhost",
        port: env.maybe("RABBITMQ_TLS_PORT").int() else 5671,
        virtual_host: env.maybe("RABBITMQ_VHOST").text() else "/",
        user: env.text("RABBITMQ_USER"),
        password: SecretBytes(env.text("RABBITMQ_PASSWORD")),
        tls: true,
        authority: env.text("RABBITMQ_CA"),
        timeout: Duration(seconds: 5.rat())
    ).connect();
    defer connection.close();
    let queue = await connection.declare_queue(name: "", durable: false, exclusive: true);
    let consumer = await connection.consumer(queue: queue.name());

    // Within cancels the wait after half a second; the native call sees the
    // cancellation and returns at once. Nothing is lost: a delivery that was
    // already on its way is requeued.
    let waiting is Within<Maybe<RabbitDelivery>> = Within(
        origin: consumer.next(Duration(seconds: 30.rat())),
        limit: Duration(seconds: rat(1, 2)),
        clock: SystemClock()
    );
    let outcome = try {
        await waiting.outcome();
        "delivered";
    }
    catch e is TimedOut {
        "timed out";
    };
    Stdout().writeln(outcome);
    0;
}
```

## API

| Object | What it is |
|---|---|
| `RabbitOptions(host, port, virtual_host, user, password, tls, authority, certificate, key, external, heartbeat, connect_timeout, timeout, recovery, recovery_delay, recovery_longest_delay, name)` | Where and how to connect; every argument is named and optional. Defaults: `localhost:5672`, `/`, `guest`, no TLS, heartbeat 20 s, connect timeout 10 s, operation timeout 10 s, recovery on (100 ms doubling to 5 s). `connect()` opens a `RabbitConnection`. |
| `RabbitConnection` | `declare_exchange`, `exchange_exists`, `declare_queue` (gives a `RabbitQueue`), `inspect_queue`, `bind_queue`/`unbind_queue`, `bind_exchange`/`unbind_exchange`, `delete_queue`, `delete_exchange`, `purge_queue`, `publisher()`, `consumer(queue, prefetch, exclusive)`, `connected()`, `recoveries()`, `close()`. Tasks may share it. |
| `RabbitPublisher` | `publish(exchange, routing_key, body, properties, mandatory, timeout)` gives a `Published`; the body is `@byte` or text. `sent()` counts publishes handed to the broker. `close()` waits for outstanding confirmations. |
| `Published` | `confirmed`, `returned(code, text)` (mandatory and unroutable), `nacked` (refused, for example by a full `reject-publish` queue), `unknown(reason)` (may be in a queue). |
| `RabbitConsumer` | `next(wait)` gives a `Maybe<RabbitDelivery>`; `subscriptions()`; `close()`. |
| `RabbitDelivery` | `body()`, `text()`, `exchange()`, `routing_key()`, `redelivered()`, `tag()`, the properties (`content_type()`, `correlation_id()`, `message_id()`, `persistent()`, `priority()`, `timestamp()`, `headers()`, …), `ack()`, `nack(requeue = true)`, `reject(requeue = false)`, `stale()`, `settled()`. |
| `MessageProperties(content_type, content_encoding, persistent, priority, correlation_id, reply_to, expiration, message_id, timestamp, kind, app_id, user_id, headers)` | Properties of a message to publish. |
| `Fields` | Headers and declaration arguments: `Fields().text("x-queue-type", "quorum").int("x-max-length", 1000).bool(...)`; read back with `text(name)`, `int(name)`, `bool(name)`. |
| `RabbitQueue` | `name()`, `messages()` (ready ones), `consumers()`. |

Arguments are either all positional or all named (Okkama does not mix them), so calls with
optional arguments name every argument, as in the examples.

## Outcomes and errors

Every failure is a `RabbitError`, grouped by what it says about the operation:

| Case | Meaning |
|---|---|
| `invalid_argument(message)` | Refused before sending (a name over 255 bytes, a bad expiration, a port out of range, …). |
| `connect_failed(message)`, `tls_failed(message)`, `auth_failed(message)` | The first connection failed; nothing was sent. |
| `unavailable(message)` | The connection is lost and was not recovered within the operation's deadline, or recovery is off. Not sent. |
| `refused(code, text)` | The broker answered with an AMQP reply code: 403 ACCESS_REFUSED, 404 NOT_FOUND, 405 RESOURCE_LOCKED, 406 PRECONDITION_FAILED, 541 for refused commands. **No effect.** The channel it closed is replaced on the next operation. |
| `unknown_outcome(message)` | Sent, or possibly sent, without an answer: the connection broke or the deadline passed. **It may have taken effect.** |
| `consumer_cancelled(message)` | The broker cancelled the subscription (its queue was deleted). |
| `stale_delivery` | `ack`/`nack`/`reject` of a delivery whose channel is gone. The broker requeues it by itself and delivers it again with `redelivered()` true. |
| `already_settled`, `closed`, `not_utf8(offset)`, `failed(code, message)` | As named. |

A publish never throws after sending: it returns `Published.unknown(reason)` instead. A
publish to a missing exchange is `unknown` with `404` in the reason, because the broker answers
by closing the channel, and with several publishes in flight the package cannot tell which one
caused it.

**No replay.** The package never sends a publish, an acknowledgement or a declaration a
second time. When the outcome is unknown, the caller decides: publish again (and accept a
possible duplicate, which consumers should be ready for anyway: AMQP delivery is at least once),
or check first. `RabbitPublisher.sent()` counts what went out; the tests use it to show that a
lost connection and a recovery add no sends.

## Lifetime

- Objects own native state and release it when they go out of scope (`destroy`). `close()`
  does it at once, bounded by `timeout`; `defer connection.close()` is the usual form.
- A connection released while publishers or consumers still use it stays open until the last
  of them is released, then closes.
- `RabbitConsumer.close()` cancels the subscription and closes its channel: the broker
  requeues every unacknowledged delivery. Deliveries still held become stale.
- A `RabbitDelivery` that goes out of scope unsettled is requeued (`basic.nack` with requeue),
  so a forgotten delivery never blocks the prefetch window.
- `RabbitPublisher.close()` waits up to `timeout` for outstanding confirmations; the callers of
  publishes still unconfirmed then get `unknown`.

## Deadlines and cancellation

Every operation runs on the extension's own two Tokio threads, while the calling Okkama task
waits on the blocking pool. `RabbitOptions.timeout` bounds each operation, recovery included;
`publish(timeout: ...)` and `next(wait)` take their own. An Okkama cancellation or a
`Within`/`Before` limit reaches the native call through the SDK's `&Cancel` (#1257), which the
call checks every 5 ms. The outcome of a cancelled operation is unknown, as the SDK contract
says: the host discards its result. A declaration channel interrupted mid-exchange is dropped,
never reused; a delivery that arrived just as the wait was cancelled is requeued.

## Recovery

When the connection breaks (broker restart, network failure, heartbeat timeout), the next
operation that needs it reconnects with backoff (`recovery_delay`, doubling up to
`recovery_longest_delay`) within its own deadline. It then declares again every exchange, queue
and binding this connection declared (in order, deletions forgotten), and only then goes on.
Publishers and consumers open new channels; consumers subscribe again on their next `next()`.

- In-flight publishes end as `unknown`; they are not sent again.
- Deliveries of the lost channel are stale; the broker requeues them.
- Queues with broker-generated names (`amq.gen-…`) are not declared again: they cannot be
  declared under that name. Consumers of such a queue get `refused(404)` after recovery.
- An exclusive queue whose old connection the broker has not dropped yet (405) is retried
  until the deadline.
- `recovery: false` turns it off: after a loss every operation throws `unavailable`.
- The first connection is not retried, so a wrong host, password or certificate fails at once.

The tests restart the broker with persistent messages in a durable queue and a transient
exchange, an exclusive queue and a binding: the counts afterwards are exact, the transient
topology routes again, and nothing was re-sent.

## TLS and authentication

- `tls: true` uses rustls (TLS 1.2 and 1.3, ring). The broker's chain and host name are always
  verified, against the bundled Mozilla roots plus `authority` (a PEM file of extra roots).
  There is no option to skip verification.
- `certificate` and `key` (PEM files; the key unencrypted PKCS#8) send a client certificate.
- Authentication is SASL PLAIN with `user` and `password`, or EXTERNAL (`external: true`), where
  the broker takes the identity from the client certificate.
- The password is an Okkama `SecretBytes`, exported only for the native call. The native side
  keeps it out of `Debug` output and builds the AMQP URI field by field, so it never appears in a
  URI string, a log or an error.

## Redaction

Error messages are written by the package and never contain a password, a URI or a message
body. A broker's reply text is forwarded (for example `PRECONDITION_FAILED - inequivalent arg
'x-max-length' for queue 'orders' in vhost 'shop'`), because RabbitMQ puts only entity names and
the virtual host into it. lapin 4.13 logs neither credentials nor message content, and the
package installs no logger.

## Limitations

- **SDK not published.** Building needs an SDK copy and a `[patch.crates-io]` entry (see
  [Installation](#installation)), and hosted CI cannot build the native library (below). The
  package's `Cargo.lock` records the SDK as a path dependency. When the SDK is published, the
  patch goes away and the lock gets regenerated.
- **No prebuilt libraries.** ABI 1 has no binary distribution, so every application builds the
  library with Rust.
- **Header values** cross as text, 64-bit integers and booleans. Received headers of other AMQP
  types (floats, decimals, byte arrays, arrays and tables, such as `x-death`) are left out and
  counted by `skipped_headers()`.
- **Not covered:** `basic.get`, transactions (`tx.*`), streams and the stream protocol,
  `multiple` acknowledgements, consumer priorities and arguments, connection-level blocked
  notifications (a blocked connection shows as publishes reaching their deadline as `unknown`),
  OAuth 2 token refresh, other SASL mechanisms (AMQPLAIN, ANONYMOUS), and AMQP 1.0.
- **One waiter per consumer.** `next()` holds the consumer while it waits; use one consumer per
  task for parallel processing.
- **Unix only**, as ABI 1.

## Tests

| What | Command | Needs |
|---|---|---|
| Test broker (RabbitMQ 4.4.1 with TLS, a reader and an EXTERNAL user) | `scripts/rabbitmq-up.sh`; `scripts/rabbitmq-down.sh [--remove]` | Docker |
| Rust unit tests | `cargo test --locked --manifest-path core/Cargo.toml --lib` | Rust |
| Rust integration tests (19): topology, refusals, properties, returns, nacks, prefetch, redelivery, concurrency, cancellation, memory-alarm deadline, forced close with an in-doubt publish and no replay, stale deliveries, broker restart, TLS, EXTERNAL, authentication | `cargo test --locked --manifest-path core/Cargo.toml --test live` (with `RABBITMQ_TEST_REQUIRED=1`, a missing broker fails) | the test broker |
| Okkama module tests | `okkama run -t src/rabbitmq.ok` | Okkama 0.7.2 |
| Okkama end-to-end through the native library (9 tests, including `Within`, concurrent tasks and TLS) | `okkama run -t --ext native/target/release/libokkama_rabbitmq.{dylib,so} tests/live.ok` | SDK copy, the test broker |
| Independent Blade project (`blade sync/build/run`) running the README examples | `scripts/readme-examples.sh`, then `scripts/consumer-smoke.sh .test/readme/quickstart.ok tests/readme/quickstart.out` | SDK copy (`OKKAMA_EXT_PATCH`), the test broker |

The test settings are `RABBITMQ_TEST_HOST`, `RABBITMQ_TEST_PORT` (35672),
`RABBITMQ_TEST_TLS_PORT` (35671), `RABBITMQ_TEST_PASSWORD`, `RABBITMQ_TEST_CERTS` and
`RABBITMQ_TEST_CONTAINER`. Their defaults are test-only placeholders for a throwaway container.
Tests that break connections (`rabbitmqctl close_all_connections`, a memory alarm, `docker
restart`) need `docker exec` access to that container.

### What CI can and cannot check

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs on pull requests with
`contents: read` permissions:

- **okkama**: released Okkama 0.7.2 (sha256 checked). It runs `okkama fmt --check`, `okkama lint`
  and `okkama check` on the module, the tests and the README examples, plus the module tests.
- **core**: rustfmt, clippy `-D warnings`, `cargo build --locked`, unit tests, and the
  integration tests against a real RabbitMQ 4.4.1 with TLS, broker restart included. A missing
  broker fails the job.
- **native-and-smoke**: syncs and compiles an independent Blade project made from the README
  examples. It then **fails on purpose with `BLOCKED`**, because the native library cannot be
  built without a public SDK. Its end-to-end tests and the Blade build and run never show as
  green. Once the SDK is reachable, set the repository variable `OKKAMA_EXT_PATCH` to
  `git=URL,rev=REV` and the same job builds and runs everything.

## Layout

| Path | Contents |
|---|---|
| `src/rabbitmq.ok` | The public Okkama module `rabbitmq`. |
| `src/native.ok` | `rabbitmq/native`: the native declarations (`okkama ext declare`, documented). |
| `native/` | The cdylib: SDK glue only (`native/src/lib.rs`). |
| `core/` | The adapter over lapin: connection, recovery, topology, publisher, consumer, failures. It does not use the SDK. |
| `tests/` | `live.ok` and the expected README output. |
| `scripts/` | The test broker, test certificates, the consumer smoke and README extraction. |
| `docs/design.md` | Client choice, threading, cancellation, recovery and no-replay design. |
| `docs/verification.md` | What was run where, with results. |

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
this package by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without
any additional terms or conditions.

The native library is built from `native/` and `core/` together with the Rust crates pinned in
`native/Cargo.lock` and the Okkama Rust SDK. Those keep their own licenses, and whoever
distributes a built library has to follow them too. The SDK crates (`okkama-ext`,
`okkama-ext-abi`, `okkama-ext-macros`) are MIT OR Apache-2.0 from Okkama `31325422a` (#1238) on;
SDK revisions before it, such as d79ec7cc4, are GPL-3.0-only, and a distributed library built
with one of those may have to meet GPL-3.0 terms.
