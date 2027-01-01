//! A cooperative checkpoint for loops whose children can all be immediately ready.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

// Amortize a wake over a burst of fast retries or pages. This counts loop
// iterations, independent of the executor and of the time an iteration takes.
pub(crate) const QUANTUM: u8 = 32;

pub(crate) struct PollBudget {
    remaining: u8,
}

impl PollBudget {
    #[cpp_contracts_macros::contract(ensures(result == 32))]
    pub(crate) fn new() -> Self {
        Self { remaining: QUANTUM }
    }

    // Keep the counter in the enclosing future, across all retries and awaits.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn charge(&mut self) -> Charge<'_> {
        Charge(self)
    }
}

pub(crate) struct Charge<'a>(&'a mut PollBudget);

impl Future for Charge<'_> {
    type Output = ();

    #[cpp_contracts_macros::contract(ensures(true))]
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let remaining = &mut self.get_mut().0.remaining;
        if *remaining == 0 {
            // Only refill on the path that gives control back. No child has
            // registered a wake for this iteration yet.
            *remaining = QUANTUM;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            *remaining = remaining.saturating_sub(1);
            Poll::Ready(())
        }
    }
}
