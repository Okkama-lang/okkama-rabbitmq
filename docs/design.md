# Design

## Client choice

The package wraps an established Rust AMQP 0-9-1 client rather than a new protocol
implementation: the owner uses these packages to exercise the native ABI (#1238).
The candidates, as of December 2026:

| Client | Version | License | Confirms | Mandatory returns | Recovery | TLS | Weight (normal deps, as configured) |
|---|---|---|---|---|---|---|---|
| **lapin** | 4.13.0 (2026-11) | MIT | A future per publish (`PublisherConfirm`) that resolves to `Ack`/`Nack`, with the returned message attached | Attached to the confirmation of that publish | Optional (`enable_auto_recover`): topology and consumers; not used here | rustls (ring or aws-lc), native-tls, openssl | about 200 crates with tokio, rustls + ring and webpki roots |
| amqprs | 2.1.5 | MIT | Channel callbacks (`publish_ack`, `publish_nack`) by delivery tag; correlation is the caller's job | A separate `publish_return` callback, not tied to a publish | None | rustls | about 50 crates |
| amiquip | 0.4.2 | MIT or Apache-2.0 | Blocking, listener based | Listener based | None | native-tls | no release since January 2022, blocking I/O |
| rabbitmq-stream-client | 0.11.0 | Apache-2.0 or MPL-2.0 | — | — | — | — | the RabbitMQ stream protocol, not AMQP 0-9-1 |

lapin was chosen. Its confirmation future carries the `basic.return` of a mandatory publish,
which is exactly the per-publish outcome the package reports (confirmed, returned, nacked,
unknown); with amqprs the adapter would have to correlate delivery tags and returns itself.
lapin is the most used Rust AMQP client, is maintained (4.13.0 fixed confirm ordering, hangs on
authentication failure and stale acks after recovery), uses rustls without OpenSSL, and lets the
adapter build the URI field by field. It is heavier than amqprs; the cost is build time only.

lapin's automatic recovery is not used. The adapter recovers itself (below) so that it decides,
and tests, what happens to in-flight work: nothing is replayed.

## Threads

Okkama's reactor is not shared with extensions, so the core runs its own Tokio runtime with two
worker threads for the process. Every network operation is a future on that runtime. The native
functions are `#[native(blocking)]`: the calling Okkama task waits on Okkama's blocking pool in
`rabbitmq_core::block_on`, which polls the SDK's `Cancel` every 5 ms (#1257). On cancellation it
aborts the future (dropped at its next await point) and returns at once; the host discards the
result.

Cancellation safety, per object:

- The admin channel (declarations) is taken out of its slot while an operation runs on it and
  put back only after a complete answer. An aborted operation drops it, which closes it.
- A consumer's `next()` polls lapin's delivery stream, which never loses an item when a poll is
  dropped. A delivery that was ready but not yet taken by the host is dropped, and an unsettled
  delivery requeues itself on drop.
- A consumer that was interrupted while subscribing closes that channel before subscribing again.
- A publish aborted after sending has an unknown outcome, like a deadline.

## Recovery

`Client::link(deadline)` gives the live connection or reconnects. Reconnection holds the link
lock, so concurrent operations wait for one attempt instead of racing. Between attempts it
sleeps `first_delay`, doubling up to `max_delay`, bounded by the caller's deadline. Only
connection failures are retried; refused credentials or TLS end the attempt at once.

On a new connection it replays the recorded topology on a temporary channel. The record holds
every declaration that succeeded, with later declarations of the same name replacing earlier
ones, and deletions and unbindings removing entries. Queues named by the broker are not recorded,
because a name beginning with `amq.` cannot be declared. A 405 on an exclusive queue (the broker
has not yet dropped the old connection) counts as a connection failure and is retried.

Publishers and consumers remember the generation of the connection their channel belongs to and
open a new channel when it changed or the channel closed.

## No replay

The adapter has no retry loop around sending. `Publisher::publish` sends at most once: errors
before sending are errors (nothing went out), and every outcome after sending is a `Published`,
`Unknown` included. The `sent` counter is incremented exactly where the frame is handed to lapin;
the live tests compare it with the number of calls across a forced close and a broker restart.

Acknowledgements are not replayed either. A delivery belongs to its channel; after the channel
is gone, `ack` fails with `stale_delivery` instead of acknowledging a different message with the
same tag on a new channel.

## Outcome classification

After sending, a lapin error is a refusal only when it is the broker's answer to that command:
a channel-level reply code (403, 404, 405, 406, …) on a channel with nothing else in flight (the
admin channel runs one declaration at a time), or a connection-level refusal of the command
(503, 530, 540, 541). Anything else, including 320 CONNECTION_FORCED and I/O errors, leaves the
outcome unknown.

Publishes on a shared channel are never classified as refused: a 404 for a missing exchange
closes the channel for every publish in flight on it, and the adapter cannot tell which publish
caused it.
