//! Stable ordering for topology updates. Preserve the shuffled order of
//! equal peers and the input order of duplicate tokens.

use std::collections::VecDeque;

/// Merge adjacent runs, reusing the input allocation for the output. Each
/// pass consumes exactly the original queue length. Only the left run
/// needs scratch space, and ties always take its first element.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn by_key<T, K: Ord>(values: &mut Vec<T>, key: impl Fn(&T) -> K) {
    let n = values.len();
    if values.iter().is_sorted_by_key(&key) {
        return;
    }
    let mut queue = VecDeque::from(std::mem::take(values));
    let mut left = VecDeque::with_capacity(n / 2);
    let mut width = 1usize;
    while width < n {
        let mut unread = n;
        while unread > 0 {
            let count = width.min(unread);
            unread = unread.saturating_sub(count);
            for _ in 0..count {
                if let Some(value) = queue.pop_front() {
                    left.push_back(value);
                }
            }
            let mut right = width.min(unread);
            unread = unread.saturating_sub(right);
            while right > 0 || !left.is_empty() {
                let take_left = right == 0
                    || matches!(
                        (left.front(), queue.front()), (Some(a), Some(b)) if key(a) <= key(b)
                    );
                let item = if take_left {
                    left.pop_front()
                } else {
                    right = right.saturating_sub(1);
                    queue.pop_front()
                };
                if let Some(value) = item {
                    queue.push_back(value);
                }
            }
        }
        width = width.saturating_mul(2);
    }
    *values = queue.into();
}

#[cfg(test)]
mod tests {
    #[test]
    fn matches_stable_order_including_partial_runs() {
        for n in 0..=257 {
            for modulus in [1, 2, 7, 257] {
                let mut items: Vec<_> = (0..n).map(|i| ((n - i) * 47 % modulus, i)).collect();
                let mut expected = items.clone();
                expected.sort_by_key(|x| x.0);
                super::by_key(&mut items, |x| x.0);
                assert_eq!(items, expected);
            }
        }
    }
}
