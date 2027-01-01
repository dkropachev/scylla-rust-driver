//! Poll worker events from a random starting position without moving their futures.

use rand::Rng;
use std::pin::Pin;
use std::task::Poll;

type Branch<'a, T> = Pin<&'a mut (dyn Future<Output = T> + Send + 'a)>;

// Each worker supplies at least one unconditional event. Rechoose the start
// for each poll so an always-ready branch cannot monopolize a busy worker.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn first<T>(branches: &mut [Branch<'_, T>]) -> T {
    std::future::poll_fn(move |cx| {
        if !branches.is_empty() {
            let start = rand::rng().random_range(0..branches.len());
            if let Some((before, after)) = branches.split_at_mut_checked(start) {
                for branch in after.iter_mut().chain(before) {
                    if let Poll::Ready(value) = branch.as_mut().poll(cx) {
                        return Poll::Ready(value);
                    }
                }
            }
        }
        Poll::Pending
    })
    .await
}

// A closed optional source becomes dormant until this race is dropped.
// In particular, do not poll a completed child again.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn some<T>(source: impl Future<Output = Option<T>>) -> T {
    match source.await {
        Some(value) => value,
        None => std::future::pending().await,
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) async fn when<F: Future>(enabled: bool, source: F) -> F::Output {
    if enabled {
        source.await
    } else {
        std::future::pending().await
    }
}

// Keep heterogeneous futures on the stack. The inner block releases every
// borrow, including losing branches, before entering the selected handler.
macro_rules! race {
    ($($event:ident = $future:expr => $handler:block $(,)?)+) => {{
        #[expect(non_camel_case_types)]
        enum Event<$($event),+> { $($event($event)),+ }
        let winner = {
            let output = $crate::utils::race::first(&mut [
                $(std::pin::pin!(futures::FutureExt::map($future, Event::$event))),+
            ]).await;
            output
        };
        match winner {
            $(Event::$event($event) => $handler),+
        }
    }};
}
pub(crate) use race;

#[cfg(test)]
mod tests {
    use super::{some, when};

    #[tokio::test]
    async fn closed_source_stays_dormant_and_disabled_future_is_never_polled() {
        let (tx, rx) = tokio::sync::oneshot::channel::<usize>();
        let mut result = std::pin::pin!(async {
            race! {
                _disabled = when(false, async { panic!("polled disabled branch"); }) => { 0 }
                _closed = some(std::future::ready(None::<()>)) => { 1 }
                value = rx => { value.unwrap() }
            }
        });
        assert!(futures::poll!(&mut result).is_pending());
        assert!(futures::poll!(&mut result).is_pending());
        tx.send(42).unwrap();
        assert_eq!(result.await, 42);
    }

    #[tokio::test]
    async fn losing_borrowed_operation_can_resume() {
        let (tx, mut rx) = tokio::sync::oneshot::channel::<usize>();
        race! {
            _waiting = &mut rx => { panic!("unexpected completion") }
            _ready = std::future::ready(()) => {
                tx.send(42).unwrap();
                assert_eq!(rx.await, Ok(42));
            }
        }
    }
}
