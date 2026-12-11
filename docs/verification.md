# Verification record

## 2026-12-11: Okkama 0.7.5 and `okkama-ext` 0.1.0 from crates.io

- **macOS arm64** (locally): released Okkama/Blade 0.7.5 (archive checked against its `.sha256`),
  the SDK from crates.io (`--locked`, a fresh `CARGO_HOME`), RabbitMQ 4.4.1 from
  `scripts/rabbitmq-up.sh`: format and check of the module, `scripts/readme-examples.sh`,
  `scripts/consumer-smoke.sh` for `quickstart` and `tls-deadline` (independent project,
  `blade sync/build/run`, output compared, `--no-native` refused), and `tests/live.ok` through the
  library the smoke built: all passed.
- **Linux x86_64** (CI, native runner): the same steps in the `native-and-smoke` job, plus the
  `okkama` and `core` jobs, all green on Okkama 0.7.5 and the crates.io SDK
  ([runs](https://github.com/Okkama-lang/okkama-rabbitmq/actions/workflows/ci.yml)).

The record below (2026-12-04) is the earlier verification with Okkama 0.7.2 and an unpublished SDK
copy.

Results of the checks run on 2026-12-04 for 0.1.0 on `work/rabbitmq-package`, with released
Okkama/Blade 0.7.2 (archives checked against their `.sha256`, installed with `install.sh
--prefix` into a private prefix) and an SDK copy of Okkama's `fix/1257-blocking-cancel`
(okkama-ext 0.1.0 with `&Cancel`). Hosted CI is described in the README under "What CI can and
cannot check".

## Broker

A throwaway Docker container started by `scripts/rabbitmq-up.sh`: `rabbitmq:4.4.1-alpine`,
AMQP and AMQPS listeners, certificates from `scripts/test-certs.sh` (a private CA, a server
certificate for localhost and 127.0.0.1, a client certificate for `okkama-external`, and an
unrelated CA), the plugin `rabbitmq_auth_mechanism_ssl`, the virtual host `okkama` and the
users `okkama`, `okkama_reader` (read only) and `okkama-external` (no password).

## macOS arm64 (host)

| Check | Result |
|---|---|
| core unit tests (`cargo test --lib`, by module) | pass |
| core integration tests (`core/tests/live.rs`) | 19/19 |
| Okkama module tests (`okkama run -t src/rabbitmq.ok`) | 3/3 |
| Okkama end-to-end through the native library (`tests/live.ok`) | 9/9, with the library built by `cargo build` and with the one `blade build` produced |
| Independent Blade project from `git archive HEAD`, pinned path dependency, `blade sync` / `blade build` / `blade run` of both README examples, output compared, `blade run --no-native` refuses | pass (about 25 s per project, cold Cargo target) |

## Linux x86_64 (Docker `linux/amd64` under emulation on the same host)

The library was cross-built in a native arm64 `rust` container (`--target
x86_64-unknown-linux-gnu`, `cargo build --release --locked`, cross gcc). It is an ELF x86-64
shared object. The released Linux Okkama 0.7.2 ran it in a `linux/amd64` container that shares
the broker container's network, so TLS to `localhost` is verified against the certificate.

| Check | Result |
|---|---|
| `okkama ext declare` of the `.so` | 42 declarations, as in `src/native.ok` |
| `okkama run -t src/rabbitmq.ok` | pass |
| `tests/live.ok` through the native library | 9/9 |
| Independent Blade project: `blade sync`, `okkama check` and `okkama lint` of both README examples | pass |
| `blade build` / `blade run` on Linux | **not done**: rustc segfaults under qemu emulation (`uncaught target signal 11`), so Blade cannot run Cargo there. The CI job runs it natively on x86_64 once the SDK is public. |

The Rust core's unit and integration tests also run natively on x86_64 in hosted CI
(ubuntu-24.04, RabbitMQ 4.4.1 with TLS, broker restart included).

## Numbers

| What | Measured |
|---|---|
| `Within` of 100 ms around `consumer.next(30 s)`, from Okkama | released after 104–111 ms (5 runs) |
| Core: cancelling a 10 s `next()` after 100 ms | released well under 600 ms (test bound) |
| Broker restart (`docker restart`) until the next operation succeeded after recovery | 2.5–2.6 s |
| Durable queue with 5 confirmed persistent messages, across the restart | 5 messages afterwards |
| Publishes handed to the broker across the restart test | 6 for 6 calls |
| Forced close (`rabbitmqctl close_all_connections`) during a publish blocked by a memory alarm | outcome `unknown` (320 CONNECTION_FORCED); 5 sends for 5 calls; the in-doubt message at most once in the queue |
| Deadline of 1 s during a memory alarm | outcome `unknown`; after the alarm the queue held the message exactly once (4 = 3 + 1), 4 sends for 4 calls |
| 4 threads × 50 publishes on one publisher (core); 4 Okkama tasks × 25 (end to end) | all confirmed, all consumed once |

## What the checks cover

- **Topology**: topic and fanout exchanges, an exchange-to-exchange binding, bind, unbind,
  purge, delete, passive checks (exists, 404), an inequivalent redeclaration (406) followed by
  working operations, and the topology record emptied by deletions.
- **Publishing**: confirmations; mandatory unroutable messages returned as `312 NO_ROUTE`;
  `nacked` from a full `x-overflow: reject-publish` queue; a missing exchange as `unknown` with
  404, with the publisher's channel replaced; all basic properties and text, integer and
  boolean headers round-trip.
- **Consuming**: a prefetch window of 2 holds the third delivery until an acknowledgement;
  `nack` with requeue redelivers with `redelivered` set; `reject` without requeue drops;
  a delivery that goes out of scope unsettled comes back; double acknowledgement is
  `already_settled`; closing a consumer after acknowledging leaves the queue empty.
- **Recovery**: forced close and broker restart; deliveries of the lost channel are
  `stale_delivery` and come back redelivered; the consumer subscribes again; transient
  exchange, exclusive queue and binding are declared again and route; `recovery: false`
  gives `unavailable`.
- **No replay**: the `sent` counter against the number of calls in every disruption test; the
  in-doubt message never appears twice.
- **Deadlines and cancellation**: `Within` around a waiting consumer, core cancellation of a
  waiting consumer, and in both cases a message published afterwards is received (nothing lost).
- **TLS and authentication**: verified TLS to `localhost` with the private CA; an unrelated CA
  is `tls_failed`; SASL EXTERNAL with the client certificate; a wrong password is `auth_failed`
  and its text does not contain the password; an unknown virtual host is `auth_failed`; the
  read-only user gets `refused(403)`; a closed port is `connect_failed`.
- **Close**: bounded, and later operations throw `closed`.
