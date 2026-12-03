//! The adapter's own Tokio runtime and the bridge from a blocking caller.
//!
//! Okkama's reactor is not shared with extensions (Okkama docs/extensions.md,
//! "Async and threads"), so every network operation runs here, on two worker
//! threads for the whole process. A native call blocks one thread of Okkama's
//! blocking pool in [`block_on`], which also watches the caller's cancellation
//! request.
use crate::error::Error;
use std::future::Future;
use std::sync::OnceLock;
use std::sync::mpsc::{RecvTimeoutError, sync_channel};
use std::time::Duration;
use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

/// How often a blocked caller looks at its cancellation request.
pub const CANCEL_POLL: Duration = Duration::from_millis(5);

/// The process-wide runtime, started on first use.
pub fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("okkama-rabbitmq")
            .enable_all()
            .build()
            .expect("okkama-rabbitmq: cannot start the Tokio runtime")
    })
}

/// Runs `future` on the adapter's runtime and blocks until it finishes, or
/// until `cancelled()` turns true. On cancellation the future is aborted (it
/// is dropped at its next await point) and `Error::Cancelled` is returned
/// at once: the operation's outcome is then unknown, and every object that
/// was in the middle of a protocol exchange discards its channel (see
/// docs/design.md, "Cancellation"). A result that was ready but not yet taken
/// is dropped, which requeues a delivery it held.
pub fn block_on<T, F>(future: F, cancelled: &(dyn Fn() -> bool + Sync)) -> Result<T, Error>
where
    T: Send + 'static,
    F: Future<Output = Result<T, Error>> + Send + 'static,
{
    if cancelled() {
        return Err(Error::Cancelled);
    }
    let (sender, receiver) = sync_channel(1);
    let task = runtime().spawn(async move {
        let _ = sender.send(future.await);
    });
    loop {
        match receiver.recv_timeout(CANCEL_POLL) {
            Ok(result) => return result,
            Err(RecvTimeoutError::Timeout) => {
                if cancelled() {
                    task.abort();
                    return Err(Error::Cancelled);
                }
            }
            Err(RecvTimeoutError::Disconnected) => {
                return Err(Error::Unknown("the operation stopped without a result".into()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    #[test]
    fn a_finished_future_gives_its_result() {
        assert_eq!(block_on(async { Ok(7) }, &|| false).unwrap(), 7);
    }

    #[test]
    fn cancellation_releases_the_caller_promptly() {
        let flag = AtomicBool::new(false);
        let started = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(50));
                flag.store(true, Ordering::SeqCst);
            });
            let result: Result<(), Error> = block_on(
                async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    Ok(())
                },
                &|| flag.load(Ordering::SeqCst),
            );
            assert!(matches!(result, Err(Error::Cancelled)));
        });
        assert!(started.elapsed() < Duration::from_millis(500), "took {:?}", started.elapsed());
    }

    #[test]
    fn a_cancelled_caller_never_starts_the_operation() {
        let ran = std::sync::Arc::new(AtomicBool::new(false));
        let seen = ran.clone();
        let result: Result<(), Error> = block_on(
            async move {
                seen.store(true, Ordering::SeqCst);
                Ok(())
            },
            &|| true,
        );
        assert!(matches!(result, Err(Error::Cancelled)));
        std::thread::sleep(Duration::from_millis(20));
        assert!(!ran.load(Ordering::SeqCst));
    }
}
