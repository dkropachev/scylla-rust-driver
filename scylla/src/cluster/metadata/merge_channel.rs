//! A single-producer single-consumer, capacity-one, merge-on-send channel.
//!
//! This is the primitive over which the metadata worker (producer) talks to the
//! cluster worker (consumer). The consumer can be busy for a long time - it
//! builds a new `ClusterState` and awaits connection pools - while the producer
//! keeps generating updates: freshly fetched metadata, partial client-routes
//! snapshots, node UP/DOWN hints, replies owed to explicit refresh requests.
//!
//! Queueing all of those would make the consumer apply stale intermediate
//! states one after another; dropping them would lose information. Instead,
//! this channel holds *at most one* in-flight value and hands the producer
//! mutable access to it, so that a new update can be **merged** into the
//! pending one ([`Sender::modify`]).
//!
//! The single-producer/single-consumer discipline is enforced statically: both
//! [`Sender::modify`] and [`Receiver::recv`] take `&mut self`, and neither
//! endpoint is `Clone`.
//!
//! # Implementation notes
//!
//! - The slot and its closed flag share a [`std::sync::Mutex`]. A merge
//!   takes the value out of the slot, runs the callback without the lock
//!   and puts the result back only if the receiver is still there.
//! - An unwinding merge closes the slot and wakes the consumer. A partial
//!   update can never reach the cluster worker.
//! - Receiver shutdown discards a queued update. Sender shutdown leaves
//!   the final update readable. Both publish closure before any wake.

use std::sync::{Arc, Mutex};

use thiserror::Error;
use tokio::sync::Notify;

struct Slot<T> {
    pending: Option<T>,
    closed: bool,
}

struct Shared<T> {
    slot: Mutex<Slot<T>>,
    /// Signals "the slot may have changed" or "the sender was dropped".
    notify: Notify,
}

/// The producing endpoint of a [`merge_channel`].
pub(crate) struct Sender<T> {
    shared: Arc<Shared<T>>,
}

/// The consuming endpoint of a [`merge_channel`].
pub(crate) struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

/// Returned when the receiver is gone or a previous merge unwound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the metadata channel is closed")]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct SendError;

/// Creates a capacity-one, merge-on-send channel.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn merge_channel<T>() -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        slot: Mutex::new(Slot {
            pending: None,
            closed: false,
        }),
        notify: Notify::new(),
    });
    (
        Sender {
            shared: Arc::clone(&shared),
        },
        Receiver { shared },
    )
}

// The callback runs outside the lock, so an unwind won't poison the mutex.
// Close explicitly before dropping the interrupted update.
struct CloseOnUnwind<'a, T>(Option<&'a Shared<T>>);

impl<T> Drop for CloseOnUnwind<'_, T> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop(&mut self) {
        if let Some(shared) = self.0 {
            if let Ok(mut slot) = shared.slot.lock() {
                slot.closed = true;
            }
            shared.notify.notify_one();
        }
    }
}

impl<T> Sender<T> {
    /// Merges an update into the pending value.
    ///
    /// `f` is applied to the currently pending value, which is `None` if the
    /// receiver already took the previous one (or if nothing was sent yet).
    ///
    /// If, after `f` returns, the slot holds a value, the receiver is notified.
    /// If `f` leaves the slot as `None` - i.e. it decided there is nothing to
    /// send, or it cancelled a previously pending update - no notification is
    /// emitted: there would be nothing for the receiver to take, and a spurious
    /// wakeup would only make it re-check the slot and park again.
    ///
    /// Returns [`SendError`] if the receiver is gone or a previous merge failed.
    /// In either case `f` is not applied.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn modify<F>(&mut self, f: F) -> Result<(), SendError>
    where
        F: FnOnce(&mut Option<T>),
    {
        let mut pending = {
            let mut slot = self.shared.slot.lock().map_err(|_| SendError)?;
            if slot.closed {
                return Err(SendError);
            }
            slot.pending.take()
        };

        let mut guard = CloseOnUnwind(Some(&self.shared));
        f(&mut pending);
        guard.0 = None;

        if pending.is_some() {
            let mut slot = self.shared.slot.lock().map_err(|_| SendError)?;
            // The receiver can disappear even on this thread in f. Drop the
            // lock before discarding the update or waking the receiver.
            if slot.closed {
                return Ok(());
            }
            slot.pending = pending;
            drop(slot);
            self.shared.notify.notify_one();
        }
        Ok(())
    }
}

impl<T> Drop for Sender<T> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop(&mut self) {
        // The flag must be set before notifying, so that a receiver woken by
        // this notification is guaranteed to observe it.
        if let Ok(mut slot) = self.shared.slot.lock() {
            slot.closed = true;
        }
        self.shared.notify.notify_one();
    }
}

impl<T> Receiver<T> {
    /// Takes the pending value without waiting.
    #[cfg_attr(not(test), expect(dead_code,))]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn try_recv(&mut self) -> Option<T> {
        self.shared.slot.lock().ok()?.pending.take()
    }

    /// Takes the pending value, awaiting until one is available.
    ///
    /// Returns `None` after a failed merge or once the sender has been
    /// dropped and the slot is empty. A final update is still delivered.
    ///
    /// This method is cancel-safe: the value is only removed from the slot when
    /// it is actually returned, and the `Notified` future is enabled (i.e.
    /// registered in the wait list) before the slot is inspected, so no wakeup
    /// can be lost by dropping the returned future.
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_signals_or_drops
            ),
            eventually(UpdateOrClosed)
        )
    )]
    pub(crate) async fn recv(&mut self) -> Option<T> {
        let shared: &Shared<T> = &self.shared;

        loop {
            let mut notified = std::pin::pin!(shared.notify.notified());
            // Register in the wait list *before* looking at the slot, so that a
            // concurrent `modify` either is seen below or wakes us up.
            notified.as_mut().enable();

            {
                let mut slot = shared.slot.lock().ok()?;
                if slot.closed || slot.pending.is_some() {
                    return slot.pending.take();
                }
            }

            notified.as_mut().await;
        }
    }
}

impl<T> Drop for Receiver<T> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop(&mut self) {
        let pending = {
            let mut slot = self
                .shared
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            slot.closed = true;
            slot.pending.take()
        };
        drop(pending);
    }
}

#[cfg(test)]
mod tests {
    use super::{SendError, merge_channel};

    #[tokio::test]
    async fn unwinding_merge_closes_the_channel_and_wakes_the_receiver() {
        let (mut tx, mut rx) = merge_channel::<u32>();
        let mut recv = std::pin::pin!(rx.recv());
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::{Context, Wake, Waker};
        struct Flag(AtomicBool);
        impl Wake for Flag {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        assert!(
            recv.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        flag.0.store(false, Ordering::Release);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = tx.modify(|slot| {
                *slot = Some(7);
                panic!("merge interrupted");
            });
        }));
        assert!(result.is_err());
        assert!(flag.0.load(Ordering::Acquire));
        assert_eq!(recv.await, None);
        let mut called = false;
        assert_eq!(tx.modify(|_| called = true), Err(SendError));
        assert!(!called);
    }

    #[tokio::test]
    async fn merges_updates_sent_before_recv() {
        let (mut tx, mut rx) = merge_channel::<Vec<u32>>();

        tx.modify(|slot| slot.get_or_insert_default().push(1))
            .unwrap();
        tx.modify(|slot| {
            // The second closure must see what the first one left behind.
            assert_eq!(slot.as_deref(), Some(&[1][..]));
            slot.get_or_insert_default().push(2);
        })
        .unwrap();

        assert_eq!(rx.recv().await, Some(vec![1, 2]));
        assert_eq!(rx.try_recv(), None);
    }

    #[tokio::test]
    async fn recv_wakes_on_later_modify() {
        let (mut tx, mut rx) = merge_channel::<u32>();

        let receiving = tokio::task::spawn(async move { rx.recv().await });

        // Let the spawned task reach the await point. Even if it does not, the
        // test still passes - the value simply is already pending.
        tokio::task::yield_now().await;

        tx.modify(|slot| *slot = Some(42)).unwrap();
        assert_eq!(receiving.await.unwrap(), Some(42));
    }

    #[tokio::test]
    async fn try_recv_is_non_blocking() {
        let (mut tx, mut rx) = merge_channel::<u32>();

        assert_eq!(rx.try_recv(), None);
        tx.modify(|slot| *slot = Some(7)).unwrap();
        assert_eq!(rx.try_recv(), Some(7));
        assert_eq!(rx.try_recv(), None);
    }

    #[tokio::test]
    async fn modify_fails_after_receiver_dropped() {
        let (mut tx, rx) = merge_channel::<u32>();
        drop(rx);

        assert_eq!(tx.modify(|slot| *slot = Some(1)), Err(SendError));
    }

    #[tokio::test]
    async fn dropping_receiver_inside_merge_releases_the_value_after_the_callback() {
        let (mut tx, rx) = merge_channel();
        let (sender, mut reply) = tokio::sync::oneshot::channel::<()>();
        tx.modify(|slot| {
            *slot = Some(sender);
            drop(rx);
        })
        .unwrap();
        assert!(matches!(
            reply.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));
        let mut called = false;
        assert_eq!(tx.modify(|_| called = true), Err(SendError));
        assert!(!called);
    }

    #[test]
    fn receive_during_merge_waits_for_the_finished_update() {
        use futures::FutureExt;

        let (mut tx, mut rx) = merge_channel::<u32>();
        tx.modify(|slot| *slot = Some(1)).unwrap();
        let shared = rx.shared.clone();
        let mut recv = std::pin::pin!(rx.recv());
        let mut parked = false;
        tx.modify(|slot| {
            *slot = Some(2);
            // Check for a locked slot first so a regression can't deadlock.
            if shared.slot.try_lock().is_ok() {
                parked = recv.as_mut().now_or_never().is_none();
            }
            *slot = Some(3);
        })
        .unwrap();
        assert!(parked);
        assert_eq!(recv.now_or_never(), Some(Some(3)));
    }

    #[tokio::test]
    async fn pending_value_survives_sender_drop() {
        let (mut tx, mut rx) = merge_channel::<u32>();

        tx.modify(|slot| *slot = Some(5)).unwrap();
        drop(tx);

        assert_eq!(rx.recv().await, Some(5));
        assert_eq!(rx.recv().await, None);
    }

    #[tokio::test]
    async fn parked_recv_wakes_on_sender_drop() {
        let (tx, mut rx) = merge_channel::<u32>();

        let receiving = tokio::task::spawn(async move { rx.recv().await });
        tokio::task::yield_now().await;

        drop(tx);
        assert_eq!(receiving.await.unwrap(), None);
    }

    #[tokio::test]
    async fn cancelled_recv_does_not_lose_value() {
        let (mut tx, mut rx) = merge_channel::<u32>();

        // Poll `recv` once so that it actually parks: it registers in the
        // wait list and enables its `Notified` future.
        {
            let mut receiving = std::pin::pin!(rx.recv());
            assert!(futures::poll!(receiving.as_mut()).is_pending());

            // The parked waiter consumes the notification emitted here...
            tx.modify(|slot| *slot = Some(9)).unwrap();

            // ...and then the future is cancelled without ever being polled
            // again, so the value is still in the slot.
        }

        assert_eq!(rx.recv().await, Some(9));
    }

    #[tokio::test]
    async fn modify_may_decide_not_to_send() {
        let (mut tx, mut rx) = merge_channel::<u32>();

        tx.modify(|slot| *slot = None).unwrap();
        assert_eq!(rx.try_recv(), None);

        // A pending update may also be retracted before it is observed.
        tx.modify(|slot| *slot = Some(1)).unwrap();
        tx.modify(|slot| *slot = None).unwrap();
        assert_eq!(rx.try_recv(), None);
    }
}
