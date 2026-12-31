//! Abstractions for timestamp generation on the client side,
//! which can be used to impose chronological order on statement
//! executions.

use std::{
    sync::atomic::AtomicI64,
    time::{SystemTime, UNIX_EPOCH},
};

use std::sync::Mutex;
use std::sync::atomic::Ordering;
use tokio::time::{Duration, Instant};
use tracing::warn;

/// The requested timestamp cannot be expressed in signed microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[error("No representable timestamp is available")]
pub struct TimestampOutOfRange;

/// Trait used to represent a timestamp generator.
pub trait TimestampGenerator: Send + Sync {
    /// Returns a timestamp in microseconds or fails before the request is sent.
    fn next_timestamp(&self) -> Result<i64, TimestampOutOfRange>;
}

/// Basic wall-clock timestamp generator. Times before the Unix epoch
/// are negative. The clock can move backwards between calls.
#[derive(Default, Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct SimpleTimestampGenerator {}

impl SimpleTimestampGenerator {
    /// Creates a new simple timestamp generator.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new() -> Self {
        SimpleTimestampGenerator {}
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn clock_micros(now: SystemTime) -> Result<i64, TimestampOutOfRange> {
    match now.duration_since(UNIX_EPOCH) {
        Ok(delta) => i64::try_from(delta.as_micros()).map_err(|_| TimestampOutOfRange),
        Err(error) => {
            let delta =
                u64::try_from(error.duration().as_micros()).map_err(|_| TimestampOutOfRange)?;
            0i64.checked_sub_unsigned(delta).ok_or(TimestampOutOfRange)
        }
    }
}

impl TimestampGenerator for SimpleTimestampGenerator {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn next_timestamp(&self) -> Result<i64, TimestampOutOfRange> {
        clock_micros(SystemTime::now())
    }
}

/// Warning configuration for MonotonicTimestampGenerator
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
struct MonotonicTimestampGeneratorWarningsCfg {
    warning_threshold: Duration,
    warning_interval: Duration,
}

/// Monotonic timestamp generator. Guarantees monotonicity of timestamps.
/// If system clock will not provide an increased timestamp, then the timestamp will
/// be artificially increased. If the config is provided and the clock skew is bigger than
/// warning_threshold (by default 1 second), then the user will be warned about
/// the skew repeatedly, with warning_interval provided in the settings (by default 1 second).
/// Remember that this generator only guarantees monotonicity within one instance of this struct!
/// If you create multiple instances the monotonicity guarantee becomes void.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct MonotonicTimestampGenerator {
    last: AtomicI64,
    /// `None` until the first warning is issued.
    last_warning: Mutex<Option<Instant>>,
    config: Option<MonotonicTimestampGeneratorWarningsCfg>,
}

impl MonotonicTimestampGenerator {
    /// Creates a new monotonic timestamp generator with default settings.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new() -> Self {
        MonotonicTimestampGenerator {
            last: AtomicI64::new(0),
            last_warning: Mutex::new(None),
            config: Some(MonotonicTimestampGeneratorWarningsCfg {
                warning_threshold: Duration::from_secs(1),
                warning_interval: Duration::from_secs(1),
            }),
        }
    }

    /// Configures the generator to warn the user if clock skew is detected.
    /// Warnings will be issued if the clock skew is bigger than `warning_threshold`
    /// and will be repeated no more than once per `warning_interval`.
    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub fn with_warning_times(
        mut self,
        warning_threshold: Duration,
        warning_interval: Duration,
    ) -> Self {
        self.config = Some(MonotonicTimestampGeneratorWarningsCfg {
            warning_threshold,
            warning_interval,
        });
        self
    }

    /// Configures the generator to not warn the user if clock skew is detected.
    #[cpp_contracts_macros::contract(ensures(result == self))]
    pub fn without_warnings(mut self) -> Self {
        self.config = None;
        self
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn compute_next(&self, last: i64, now: SystemTime) -> Result<i64, TimestampOutOfRange> {
        let current = clock_micros(now)?;
        if current > last {
            return Ok(current);
        }

        let next = last.checked_add(1).ok_or(TimestampOutOfRange)?;
        let skew = last.abs_diff(current);
        if let Some(cfg) = &self.config
            && u128::from(skew) > cfg.warning_threshold.as_micros()
        {
            let mut last_warn = self
                .last_warning
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let now = Instant::now();
            // If the next warning time is unrepresentable, never warn again.
            if last_warn.is_none_or(|prev| {
                prev.checked_add(cfg.warning_interval)
                    .is_some_and(|next_allowed| now >= next_allowed)
            }) {
                *last_warn = Some(now);
                drop(last_warn);
                warn!(
                    "Clock skew detected. The current time ({current}) was {skew} microseconds behind the last generated timestamp ({last}). Advancing to {next}."
                );
            }
        }
        Ok(next)
    }
}

impl Default for MonotonicTimestampGenerator {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampGenerator for MonotonicTimestampGenerator {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn next_timestamp(&self) -> Result<i64, TimestampOutOfRange> {
        loop {
            let last = self.last.load(Ordering::SeqCst);
            let cur = self.compute_next(last, SystemTime::now())?;
            if self
                .last
                .compare_exchange(last, cur, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return Ok(cur);
            }
        }
    }
}

#[test]
fn monotonic_timestamp_generator_is_monotonic() {
    const NUMBER_OF_ITERATIONS: u32 = 1000;

    let mut prev = None;
    let mut cur;
    let generator = MonotonicTimestampGenerator::new();
    for _ in 0..NUMBER_OF_ITERATIONS {
        cur = generator.next_timestamp().unwrap();
        if let Some(prev_val) = prev {
            assert!(cur > prev_val);
        }
        prev = Some(cur);
    }
}

#[test]
fn monotonic_timestamp_generator_is_monotonic_with_concurrency() {
    use std::collections::HashSet;
    use std::sync::Arc;

    const NUMBER_OF_ITERATIONS: usize = 1000;
    const NUMBER_OF_THREADS: usize = 10;
    let generator = Arc::new(MonotonicTimestampGenerator::new());
    let timestamps_sets: Vec<_> = std::thread::scope(|s| {
        (0..NUMBER_OF_THREADS)
            .map(|_| {
                s.spawn(|| {
                    let timestamps: Vec<i64> = (0..NUMBER_OF_ITERATIONS)
                        .map(|_| generator.next_timestamp().unwrap())
                        .collect();
                    assert!(timestamps.windows(2).all(|w| w[0] < w[1]));
                    let timestamps_set: HashSet<i64> = HashSet::from_iter(timestamps);
                    assert_eq!(
                        timestamps_set.len(),
                        NUMBER_OF_ITERATIONS,
                        "Colliding values in a single thread"
                    );
                    timestamps_set
                })
            })
            .map(|handle| handle.join().unwrap())
            .collect()
    });

    let full_set: HashSet<i64> = timestamps_sets.iter().flatten().copied().collect();
    assert_eq!(
        full_set.len(),
        NUMBER_OF_ITERATIONS * NUMBER_OF_THREADS,
        "Colliding values between threads"
    );
}

#[test]
fn monotonic_timestamp_generator_huge_warning_interval_does_not_panic() {
    let generator = MonotonicTimestampGenerator::new()
        .with_warning_times(Duration::from_millis(1), Duration::MAX);
    // Simulate a clock far behind the last generated timestamp.
    let far_future = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
        + 10_000_000;
    generator.last.store(far_future, Ordering::SeqCst);
    for _ in 0..3 {
        generator.next_timestamp().unwrap();
    }
}

#[test]
fn clocks_before_epoch_and_exhausted_sequences() {
    let before = UNIX_EPOCH - Duration::from_micros(17);
    assert_eq!(clock_micros(before), Ok(-17));
    let generator = MonotonicTimestampGenerator::new().without_warnings();
    assert_eq!(generator.compute_next(0, before), Ok(1));
    assert_eq!(generator.compute_next(i64::MAX - 1, before), Ok(i64::MAX));
    generator.last.store(i64::MAX, Ordering::SeqCst);
    assert_eq!(generator.next_timestamp(), Err(TimestampOutOfRange));
    assert_eq!(generator.last.load(Ordering::SeqCst), i64::MAX);
}
