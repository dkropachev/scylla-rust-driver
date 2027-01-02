//! Exercise ownership across Tokio channels and callbacks using real proxy frames.

use super::*;
use std::sync::atomic::AtomicUsize;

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
