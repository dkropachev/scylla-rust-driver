//! Exercise ownership across Tokio channels and callbacks using real proxy frames.

use super::*;
use std::sync::Weak;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Wake, Waker};

// A feedback consumer can change rules from its waker. Probe the same
// acquisition with try_lock so a regression fails instead of hanging.
struct LockProbe<T> {
    lock: Weak<Mutex<T>>,
    observed: UnboundedSender<bool>,
}

impl<T: Send> Wake for LockProbe<T> {
    fn wake(self: Arc<Self>) {
        let unlocked = self.lock.upgrade().unwrap().try_lock().is_ok();
        let _ = self.observed.send(unlocked);
    }
}

pub(super) fn observe_wake<T: Send + 'static, M>(
    lock: &Arc<Mutex<T>>,
    receiver: &mut UnboundedReceiver<M>,
) -> UnboundedReceiver<bool> {
    let (observed, result) = mpsc::unbounded_channel();
    let waker = Waker::from(Arc::new(LockProbe {
        lock: Arc::downgrade(lock),
        observed,
    }));
    assert!(
        receiver
            .poll_recv(&mut Context::from_waker(&waker))
            .is_pending()
    );
    result
}

struct EventBody(Arc<AtomicUsize>);

impl AsRef<[u8]> for EventBody {
    fn as_ref(&self) -> &[u8] {
        b"event"
    }
}

impl Drop for EventBody {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn last_channel_or_frame_owner_releases_the_event_body() {
    let node = RunningNode {
        request_rules: Arc::default(),
        response_rules: None,
        cc_event_sender: Arc::default(),
    };
    let (first, mut first_rx) = mpsc::unbounded_channel();
    let (second, second_rx) = mpsc::unbounded_channel();
    lock_state(&node.cc_event_sender).extend([(1, first), (2, second)]);
    let drops = Arc::<AtomicUsize>::default();
    let event = || Bytes::from_owner(EventBody(drops.clone()));

    assert!(node.inject_event_to_cc(event()));
    let frame = first_rx.try_recv().unwrap();
    drop(second_rx); // Discard the other queued copy.
    assert_eq!(frame.body, b"event"[..]);
    assert_eq!(drops.load(Ordering::Relaxed), 0);
    drop(frame);
    assert_eq!(drops.load(Ordering::Relaxed), 1);

    drop(first_rx);
    assert!(!node.inject_event_to_cc(event()));
    assert!(lock_state(&node.cc_event_sender).is_empty());
    assert_eq!(drops.load(Ordering::Relaxed), 2);
}

#[test]
fn event_send_wakes_outside_the_registration_lock() {
    let node = RunningNode {
        request_rules: Arc::default(),
        response_rules: None,
        cc_event_sender: Arc::default(),
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    lock_state(&node.cc_event_sender).insert(1, tx);
    let mut observations = observe_wake(&node.cc_event_sender, &mut rx);

    assert!(node.inject_event_to_cc(Bytes::from_static(b"event")));
    assert!(
        observations.try_recv().unwrap(),
        "registration lock held during wake"
    );
    assert_eq!(rx.try_recv().unwrap().opcode, ResponseOpcode::Event);
}

#[test]
fn event_delivery_preserves_a_replacement_registration() {
    struct Replace<F>(F);

    impl<F: Fn()> Wake for Replace<F> {
        fn wake(self: Arc<Self>) {
            (self.0)();
        }
    }

    let node = RunningNode {
        request_rules: Arc::default(),
        response_rules: None,
        cc_event_sender: Arc::default(),
    };
    let receivers = [0, 1].map(|id| {
        let (tx, rx) = mpsc::unbounded_channel();
        lock_state(&node.cc_event_sender).insert(id, tx);
        Arc::new(Mutex::new(rx))
    });
    let (new_tx, mut new_rx) = mpsc::unbounded_channel();
    let replaced = Arc::new(AtomicBool::new(false));

    // Whichever send comes first retires the other receiver and reuses
    // its connection number. The failed send belongs to the old channel.
    for (id, rx) in receivers.iter().enumerate() {
        let other = 1 - id;
        let retiring = Arc::downgrade(&receivers[other]);
        let registry = Arc::downgrade(&node.cc_event_sender);
        let replacement = new_tx.clone();
        let replaced = replaced.clone();
        let waker = Waker::from(Arc::new(Replace(move || {
            // Dropping the last sender can wake the retired receiver.
            // Only the first wake should replace a registration.
            if replaced.swap(true, Ordering::Relaxed) {
                return;
            }
            lock_state(&retiring.upgrade().unwrap()).close();
            registry
                .upgrade()
                .unwrap()
                .try_lock()
                .unwrap()
                .insert(other, replacement.clone());
        })));
        assert!(
            lock_state(rx)
                .poll_recv(&mut Context::from_waker(&waker))
                .is_pending()
        );
    }
    assert!(node.inject_event_to_cc(Bytes::from_static(b"first")));
    assert_eq!(lock_state(&node.cc_event_sender).len(), 2);
    assert!(matches!(new_rx.try_recv(), Err(TryRecvError::Empty)));
    assert!(node.inject_event_to_cc(Bytes::from_static(b"second")));
    assert_eq!(new_rx.try_recv().unwrap().body, b"second"[..]);
}
