//! Poll a real connection through queue, reader and parent task boundaries.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake, Waker};

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn queue_service_and_response_wake_the_latest_task() {
    crate::test_utils::setup_tracing();
    let (connection, mut receiver) = fixture();
    let permit = connection
        .router_handle
        .submit_channel
        .try_reserve()
        .unwrap();
    let mut pending =
        std::pin::pin!(connection.send_request(&request::Options {}, false, false, None));
    let first = Arc::<Count>::default();
    let last = Arc::<Count>::default();
    let w1 = Waker::from(first.clone());
    let w2 = Waker::from(last.clone());
    let mut c1 = Context::from_waker(&w1);
    let mut c2 = Context::from_waker(&w2);
    assert!(pending.as_mut().poll(&mut c1).is_pending());
    assert!(receiver.try_recv().is_err());
    drop(permit);
    assert_eq!(first.0.load(Ordering::Relaxed), 1);
    assert!(pending.as_mut().poll(&mut c1).is_pending());
    let stream = submitted(&mut receiver);
    assert!(pending.as_mut().poll(&mut c2).is_pending());
    reply(&connection, stream);
    assert_eq!(first.0.load(Ordering::Relaxed), 1);
    assert_eq!(last.0.load(Ordering::Relaxed), 1);
    assert!(matches!(poll!(&mut pending), std::task::Poll::Ready(Ok(_))));
}

#[tokio::test]
async fn selection_drops_waiter_and_join_observes_closure() {
    crate::test_utils::setup_tracing();
    let (connection, mut receiver) = fixture();
    let permit = connection
        .router_handle
        .submit_channel
        .try_reserve()
        .unwrap();
    tokio::select! {
        biased;
        _ = connection.send_request(&request::Options {}, false, false, None) => panic!("full queue"),
        () = std::future::ready(()) => {}
    }
    drop(permit);
    let permit = connection
        .router_handle
        .submit_channel
        .try_reserve()
        .unwrap();
    let worker = connection.clone();
    let (sent, waiting) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut request =
            std::pin::pin!(worker.send_request(&request::Options {}, false, false, None));
        assert!(poll!(&mut request).is_pending());
        sent.send(()).unwrap();
        request.await
    });
    tokio::time::timeout(LIMIT, waiting).await.unwrap().unwrap();
    receiver.close();
    assert!(matches!(
        tokio::time::timeout(LIMIT, task).await.unwrap().unwrap(),
        Err(InternalRequestError::BrokenConnection(_))
    ));
    drop(permit);
    assert!(
        tokio::time::timeout(LIMIT, receiver.recv())
            .await
            .unwrap()
            .is_none()
    );
}
