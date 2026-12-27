//! Count generated, delivered and cancelled futures independently.

use super::*;
use std::cell::Cell;
use tokio::sync::oneshot;

struct Guard<'a>(&'a Cell<usize>);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[tokio::test(start_paused = true)]
async fn retry_accounting_simultaneous_successes_and_caller_drop() {
    crate::test_utils::setup_tracing();
    for retries in [0, 1, 3] {
        for finish in [false, true] {
            let policy = SimpleSpeculativeExecutionPolicy {
                max_retry_count: retries,
                retry_interval: Duration::from_secs(1),
            };
            let created = Cell::new(0);
            let dropped = Cell::new(0);
            let returned = Cell::new(0);
            let (senders, mut receivers): (Vec<_>, _) = (0..=retries)
                .map(|_| oneshot::channel::<()>())
                .unzip::<_, _, Vec<_>, Vec<_>>();
            let mut request = Box::pin(super::super::execute(&policy, &EMPTY_CONTEXT, |retry| {
                let id = created.get();
                assert_eq!(retry, id != 0);
                created.set(id + 1);
                let guard = Guard(&dropped);
                let returned = &returned;
                let receiver = receivers.pop().expect("extra launch");
                async move {
                    let _guard = guard;
                    receiver.await.unwrap();
                    returned.set(returned.get() + 1);
                    Some(Ok(id))
                }
            }));
            // Drive the final timer even with no retry credit left.
            for n in 0..=retries + 1 {
                if n != 0 {
                    tokio::time::advance(policy.retry_interval).await;
                }
                assert!(futures::poll!(&mut request).is_pending());
                assert_eq!(created.get(), (n + 1).min(retries + 1));
                assert_eq!(dropped.get(), 0);
            }
            if finish {
                // Make every result available before the next poll. Any one may win.
                for sender in senders {
                    sender.send(()).unwrap();
                }
                assert!(request.as_mut().await.unwrap() <= retries);
                assert_eq!(dropped.get(), retries + 1);
            }
            drop(request);
            assert_eq!(dropped.get(), retries + 1);
            assert_eq!(returned.get(), usize::from(finish));
        }
    }
}
