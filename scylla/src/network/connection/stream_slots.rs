//! Stream ids of a connection, and the slots through which responses reach the
//! requests waiting for them.
//!
//! Slot states are private to this module, so the rules that tie them to the
//! stream id bitmap are kept here.

use super::{OLD_AGE_ORPHAN_THRESHOLD, TaskResponse};
use crate::errors::{BrokenConnectionError, BrokenConnectionErrorKind};
use crate::frame::SerializedRequest;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{self, AtomicU64};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tokio::sync::{AcquireError, Notify, OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::time::Instant;

// Slot transitions publish a complete enum value at a time. Cleanup must
// still release permits and wake waiters after a callback unwinds.
#[cpp_contracts_macros::contract(ensures(true))]
fn lock_state<T>(mutex: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Number of stream ids usable on one connection, i.e. the maximum number of
/// requests in flight on it. Every id in `0..MAX_IN_FLIGHT_REQUESTS` is
/// allocatable; none is reserved.
pub(crate) const MAX_IN_FLIGHT_REQUESTS: usize = i16::MAX as usize + 1;

/// Number of stream ids in one block of the `used` bitmap.
const BLOCK_BITS: usize = u64::BITS as usize;

// Slots are allocated in segments: the first one has `FIRST_SEGMENT_SIZE`
// slots, and each next one doubles the total. This way a connection only
// allocates slots for as many requests as it had in flight at once.
const FIRST_SEGMENT_SIZE: usize = 64;
const SEGMENT_COUNT: usize = (MAX_IN_FLIGHT_REQUESTS / FIRST_SEGMENT_SIZE).ilog2() as usize + 1;

// Each stream id must have exactly one bit and one slot.
const _: () = {
    // `allocate` casts stream ids from `usize` to `i16`.
    assert!(MAX_IN_FLIGHT_REQUESTS <= i16::MAX as usize + 1);
    assert!(MAX_IN_FLIGHT_REQUESTS.is_multiple_of(BLOCK_BITS));
    assert!(FIRST_SEGMENT_SIZE << (SEGMENT_COUNT - 1) == MAX_IN_FLIGHT_REQUESTS);
};

// Each stream id recovers exactly the block and bit used to claim it.
#[inline]
#[cpp_contracts_macros::contract(
    requires(block < 512 && offset < 64),
    ensures(result >= 0 && result == block * 64 + offset &&
        result.cast_unsigned() / 64 == block && result.cast_unsigned() % 64 == offset)
)]
fn stream_id(block: usize, offset: u32) -> i16 {
    (block * BLOCK_BITS + offset as usize) as i16
}

#[inline]
#[cpp_contracts_macros::contract(
    requires(offset < 64),
    ensures(result == (1u64 << offset))
)]
fn stream_mask(offset: u32) -> u64 {
    1u64 << offset
}

// The observed value is the previous word at the atomic operation.
// No other load can tell the caller whether it won the allocation.
#[inline]
#[cpp_contracts_macros::contract(
    ordering(Acquire),
    modifies(word),
    ensures(result == old(word) && word == (old(word) | bit) && (word & bit) == bit &&
        ((word ^ result) & bit) == (word ^ result))
)]
fn claim_bit(word: &AtomicU64, bit: u64) -> u64 {
    word.fetch_or(bit, atomic::Ordering::Acquire)
}

#[inline]
#[cpp_contracts_macros::contract(ensures(result == ((previous & bit) == 0)))]
fn won_claim(previous: u64, bit: u64) -> bool {
    previous & bit == 0
}

#[inline]
#[cpp_contracts_macros::contract(
    ordering(Release),
    modifies(word),
    ensures(result == old(word) && word == (old(word) & keep) &&
        (word & keep) == (result & keep))
)]
fn clear_bit(word: &AtomicU64, keep: u64) -> u64 {
    word.fetch_and(keep, atomic::Ordering::Release)
}

pub(super) enum KeyspaceRequest {
    Prepare,
    Use,
}

/// Fair shared/exclusive admission per connection. Keep ownership separate
/// from the response waiter: a cancelled request can still reach the peer,
/// and a completed request can sit unpolled indefinitely.
pub(super) struct KeyspaceOrder {
    permits: Arc<Semaphore>,
    in_flight: StdMutex<HashMap<i16, OwnedSemaphorePermit>>,
}

impl KeyspaceOrder {
    // Leave room to observe stream exhaustion even if every ID is preparing.
    const CAPACITY: usize = MAX_IN_FLIGHT_REQUESTS + 1;

    #[cpp_contracts_macros::contract(ensures(true))]
    fn new() -> Self {
        Self {
            permits: Arc::new(Semaphore::new(Self::CAPACITY)),
            in_flight: StdMutex::new(HashMap::new()),
        }
    }

    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_responds_or_closes
            ),
            eventually(SlotOrClosed)
        )
    )]
    pub(super) async fn acquire(
        &self,
        kind: KeyspaceRequest,
    ) -> Result<OwnedSemaphorePermit, AcquireError> {
        let count = match kind {
            KeyspaceRequest::Prepare => 1,
            KeyspaceRequest::Use => Self::CAPACITY as u32,
        };
        Arc::clone(&self.permits).acquire_many_owned(count).await
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn register(&self, id: i16, access: OwnedSemaphorePermit) -> bool {
        let mut in_flight = lock_state(&self.in_flight);
        // fail_all can race a sender that already reserved channel capacity.
        // If close already drained the map, the scan or allocation itself
        // will publish the terminal error for this stream.
        if !self.permits.is_closed() {
            let std::collections::hash_map::Entry::Vacant(entry) = in_flight.entry(id) else {
                return false;
            };
            entry.insert(access);
        }
        true
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn received(&self, id: i16) {
        // The writer receives the frame after registration. The same router
        // task polls writer and reader, and a matching peer response follows
        // that write. The permit therefore remains taken at this check unless
        // the connection has already closed.
        if self.permits.available_permits() == Self::CAPACITY {
            return;
        }
        let access = lock_state(&self.in_flight).remove(&id);
        // Releasing access can wake arbitrary code. Hold no mutex here.
        drop(access);
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn close(&self) {
        self.permits.close();
        let in_flight = std::mem::take(&mut *lock_state(&self.in_flight));
        drop(in_flight);
    }
}

/// Stream ids of a connection, and the slots through which responses reach the
/// requests waiting for them.
///
/// Requests allocate stream ids themselves, so handing a response over needs no
/// per-request allocation.
pub(super) struct StreamSlots {
    /// Bit `i % BLOCK_BITS` of block `i / BLOCK_BITS` is set if stream id `i`
    /// is allocated.
    // Only changed by read-modify-write operations, which keeps a release of
    // a bit paired with its next claim, whatever other bits change in between.
    used: Box<[AtomicU64]>,
    /// Segment 0 holds the slots of stream ids `0..FIRST_SEGMENT_SIZE`, and
    /// segment `k > 0` those of `(FIRST_SEGMENT_SIZE << (k - 1))..(FIRST_SEGMENT_SIZE << k)`.
    segments: [OnceLock<Box<[StdMutex<SlotState>]>>; SEGMENT_COUNT],
    // Writers hold a slot lock first. Readers never acquire a slot lock here.
    orphans: StdMutex<OrphanageTracker>,
    /// Set by the first [`fail_all`](Self::fail_all). After it, a request
    /// that allocates a stream id fails with this error at once.
    closed: OnceLock<BrokenConnectionError>,
    /// Initialized by the lifetime monitor before its first snapshot.
    orphan_inserted: OnceLock<Notify>,
    pub(super) keyspace: KeyspaceOrder,
}

#[derive(Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
enum SlotState {
    /// The stream id is not allocated.
    #[default]
    Free,
    /// A request waits for the response.
    Waiting(Option<Waker>),
    /// The response arrived, but the request has not taken it yet.
    Ready(Result<TaskResponse, BrokenConnectionError>),
    /// The request stopped waiting before the response arrived.
    Orphaned,
}

// A cancelled waiter must retain its reservation until the late response.
// The logical tag is the variant index in SlotState, independent of layout.
#[inline]
#[cpp_contracts_macros::contract(ensures(result == (state.tag == 1)))]
fn needs_orphan_tracking(state: &SlotState) -> bool {
    matches!(state, SlotState::Waiting(_))
}

#[cfg(scylla_contract_mutations)]
#[allow(dead_code)]
#[cpp_contracts_macros::contract(ensures(result == (state.tag == 1)))]
fn premature_release(state: &SlotState) -> bool {
    matches!(state, SlotState::Ready(_))
}

impl StreamSlots {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn new() -> Self {
        Self {
            used: (0..MAX_IN_FLIGHT_REQUESTS / BLOCK_BITS)
                .map(|_| AtomicU64::new(0))
                .collect(),
            segments: Default::default(),
            orphans: StdMutex::new(OrphanageTracker::new()),
            closed: OnceLock::new(),
            orphan_inserted: OnceLock::new(),
            keyspace: KeyspaceOrder::new(),
        }
    }

    /// Allocates a stream id for `request` and sends it, or returns `None`
    /// if a complete scan finds no id it can claim.
    // `#[inline]`, like `ResponseFuture::poll`, so that the request path in
    // `connection` can inline it from another codegen unit.
    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn submit<'a>(
        &'a self,
        permit: mpsc::Permit<'_, SerializedRequest>,
        mut request: SerializedRequest,
    ) -> Option<ResponseFuture<'a>> {
        let stream = self.allocate()?;
        request.set_stream(stream.id);
        permit.send(request);
        Some(ResponseFuture {
            stream: Some(stream),
        })
    }

    /// Install the permit under the allocated ID before the writer can
    /// receive the frame. No suspension separates allocation and submission.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn submit_keyspace<'a>(
        &'a self,
        permit: mpsc::Permit<'_, SerializedRequest>,
        mut request: SerializedRequest,
        access: OwnedSemaphorePermit,
    ) -> Option<ResponseFuture<'a>> {
        let stream = self.allocate()?;
        if !self.keyspace.register(stream.id, access) {
            // Nothing went on the wire. No late response is possible.
            *lock_state(stream.slot) = SlotState::Free;
            stream.release();
            return None;
        }
        request.set_stream(stream.id);
        permit.send(request);
        Some(ResponseFuture {
            stream: Some(stream),
        })
    }

    /// Allocates a stream id in one pass. A concurrent release can make an
    /// id available after the scan has already ruled it out.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn allocate(&self) -> Option<AllocatedStream<'_>> {
        for (block_index, block) in (0..self.used.len()).zip(self.used.iter()) {
            // Never issue an id outside the wire range, even if storage grows.
            if block_index >= MAX_IN_FLIGHT_REQUESTS / BLOCK_BITS {
                break;
            }
            let mut used = block.load(atomic::Ordering::Relaxed);
            loop {
                let offset = used.trailing_ones();
                if offset >= u64::BITS {
                    break;
                }
                let bit = stream_mask(offset);
                #[cfg(test)]
                tests::allocation::before_claim(self, bit);
                // `Acquire` pairs with the `Release` in `release`, so the previous
                // owner's reset of the slot happens before this request uses it.
                let previous = claim_bit(block, bit);
                if won_claim(previous, bit) {
                    let id = stream_id(block_index, offset);
                    let Some(slot) = self.slot(id) else {
                        clear_bit(block, !bit);
                        return None;
                    };
                    {
                        let mut state = lock_state(slot);
                        if !matches!(*state, SlotState::Free) {
                            // Preserve the occupied reservation. Only its
                            // original owner may release it.
                            used |= bit;
                            continue;
                        }
                        // `slot` can create the segment. The fence comes after it,
                        // and `closed` is read under the slot lock. See `fail_all`.
                        atomic::fence(atomic::Ordering::SeqCst);
                        *state = match self.closed.get() {
                            // No response can arrive on a closed connection.
                            Some(error) => SlotState::Ready(Err(error.clone())),
                            None => SlotState::Waiting(None),
                        };
                    }
                    return Some(AllocatedStream {
                        streams: self,
                        slot,
                        id,
                        released: false,
                    });
                }
                // Remember every id seen in use, including the bit we just lost.
                // The low run of ones grows on each loss, so we try at most
                // BLOCK_BITS candidates even if earlier ids are released.
                used |= previous;
            }
        }
        None
    }

    /// Frees stream `id`. Its slot must already be `Free`.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn release(&self, id: i16) {
        let id = id as usize;
        // `Release` makes the slot's reset to `Free` visible to the next owner of
        // the id, see `allocate`.
        if let Some(word) = self.used.get(id / BLOCK_BITS) {
            clear_bit(word, !stream_mask((id % BLOCK_BITS) as u32));
        }
    }

    /// Returns the segment holding the slot of stream `id`, and the slot's index in it.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn locate(id: i16) -> (usize, usize) {
        let id = id as usize;
        match (id / FIRST_SEGMENT_SIZE).checked_ilog2() {
            None => (0, id),
            Some(log) => (
                (log as usize).saturating_add(1),
                id.saturating_sub(FIRST_SEGMENT_SIZE.wrapping_shl(log)),
            ),
        }
    }

    /// Returns the number of slots in segment `segment`.
    #[cpp_contracts_macros::contract(
        requires(segment < 10),
        ensures(
            result >= 64
                && result == if segment == 0 { 64usize } else { 64usize << segment.wrapping_sub(1usize) }
        )
    )]
    fn segment_size(segment: usize) -> usize {
        if segment == 0 {
            FIRST_SEGMENT_SIZE
        } else {
            FIRST_SEGMENT_SIZE << (segment - 1)
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn slot(&self, id: i16) -> Option<&StdMutex<SlotState>> {
        let (segment, index) = Self::locate(id);
        if segment >= SEGMENT_COUNT {
            return None;
        }
        let segment_size = Self::segment_size(segment);
        self.segments
            .get(segment)?
            .get_or_init(|| (0..segment_size).map(|_| Default::default()).collect())
            .get(index)
    }

    /// Hands the response over to the request that was sent on stream `id`.
    /// Returns `false` if there is no such request.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn complete(&self, id: i16, response: TaskResponse) -> bool {
        let (segment, index) = Self::locate(id);
        let Some(slot) = self
            .segments
            .get(segment)
            .and_then(OnceLock::get)
            .and_then(|slots| slots.get(index))
        else {
            return false;
        };
        let mut state = lock_state(slot);
        match std::mem::take(&mut *state) {
            SlotState::Waiting(waker) => {
                *state = SlotState::Ready(Ok(response));
                drop(state);
                if let Some(waker) = waker {
                    waker.wake();
                }
                true
            }
            SlotState::Orphaned => {
                lock_state(&self.orphans).remove(id);
                drop(state);
                self.release(id);
                true
            }
            unexpected @ (SlotState::Free | SlotState::Ready(_)) => {
                *state = unexpected;
                false
            }
        }
    }

    /// Returns the error that [`fail_all`](Self::fail_all) set, or `None` if
    /// it did not run yet.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn closed_error(&self) -> Option<BrokenConnectionError> {
        self.closed.get().cloned()
    }

    /// Fails all requests that wait for a response. Requests that allocate a
    /// stream id after this call fail at once.
    ///
    /// Only the first call sets the error. The next calls use the same error.
    ///
    /// This does not wait, so a `Drop` can call it. Thus, the requests also
    /// fail when the router is aborted.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub(super) fn fail_all(&self, error: &BrokenConnectionError) {
        let error = self.closed.get_or_init(|| error.clone());
        // Do not miss a request that allocates a stream id while this runs.
        // This sets `closed`, then reads which segments exist. `allocate`
        // gets its segment, which can create it, then reads `closed`. These
        // are two different variables, so acquire and release (as in
        // `OnceLock`) let both reads see the old values. Then this skips the
        // segment, and the request waits forever. The `SeqCst` fences here
        // and in `allocate` prevent this. One of the two fences is first:
        // - This fence is first: `allocate` sees `closed`, and it fails the
        //   request itself.
        // - The fence in `allocate` is first: this sees the segment and locks
        //   the slot. The slot lock then orders the two:
        //   - If `allocate` locked the slot first, the slot is `Waiting`, and
        //     this fails the request.
        //   - If this locked the slot first, `allocate` sees `closed` when it
        //     locks the slot, and it fails the request itself.
        atomic::fence(atomic::Ordering::SeqCst);
        // Wake admissions before the potentially long scan. Late
        // submissions now see either the closed gate or this scan.
        self.keyspace.close();
        let slots = self
            .segments
            .iter()
            .filter_map(OnceLock::get)
            .flat_map(|slots| slots.iter());
        for slot in slots {
            let mut state = lock_state(slot);
            if let SlotState::Waiting(waker) = &mut *state {
                let waker = waker.take();
                *state = SlotState::Ready(Err(error.clone()));
                drop(state);
                if let Some(waker) = waker {
                    waker.wake();
                }
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn notify_orphan(&self) {
        if let Some(signal) = self.orphan_inserted.get() {
            signal.notify_one();
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn remaining_lifetime(&self, limit: Duration) -> Option<Duration> {
        let tracker = lock_state(&self.orphans);
        let since = tracker.oldest_time()?;
        Some(limit.saturating_sub(since.elapsed()))
    }

    /// One monitor per connection. An insert before the first snapshot
    /// is visible under the mutex. Later inserts see the initialized signal.
    /// A notification between the empty snapshot and the wait leaves a
    /// permit, so even a single orphan can never lose its wake.
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                timer_eventually_fires
            ),
            eventually(OrphanRetiredOrExpired)
        )
    )]
    pub(super) async fn expire_orphan(&self, limit: Duration) -> Result<(), BrokenConnectionError> {
        let signal = self.orphan_inserted.get_or_init(Notify::new);
        loop {
            match self.remaining_lifetime(limit) {
                None => signal.notified().await,
                Some(delay) => {
                    if delay.is_zero() {
                        return Err(BrokenConnectionErrorKind::OrphanLifetimeExceeded(limit).into());
                    }
                    // All later inserts have deadlines at least as late as
                    // this one. Always recheck after sleep, because a reply
                    // could have retired the oldest orphan in the meantime.
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(super) fn old_orphans_count(&self) -> usize {
        lock_state(&self.orphans).orphans_older_than(OLD_AGE_ORPHAN_THRESHOLD)
    }
}

/// Waits for the response to a request sent by [`StreamSlots::submit`].
///
/// Dropping it before the response is taken (e.g. when the request is
/// cancelled) marks the stream id as orphaned if the response may still
/// arrive, or releases it.
#[must_use = "`submit` sent the request already, and dropping this future discards its response"]
pub(super) struct ResponseFuture<'a> {
    /// `None` once the response is taken, which releases the stream id.
    stream: Option<AllocatedStream<'a>>,
}

impl Future for ResponseFuture<'_> {
    type Output = Result<TaskResponse, BrokenConnectionError>;

    #[inline]
    #[cpp_contracts_macros::contract(ensures(true))]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(stream) = self.stream.take() else {
            return Poll::Ready(Err(BrokenConnectionErrorKind::ResponseAlreadyTaken.into()));
        };
        let response = stream.poll_response(cx);
        if response.is_pending() {
            self.stream = Some(stream);
        } else {
            stream.release();
        }
        response
    }
}

/// A stream id allocated for a request.
///
/// Dropping it before the response is taken marks the stream id as orphaned if
/// the response may still arrive, or releases it.
struct AllocatedStream<'a> {
    streams: &'a StreamSlots,
    slot: &'a StdMutex<SlotState>,
    id: i16,
    released: bool,
}

impl AllocatedStream<'_> {
    /// Takes the response if it arrived. Otherwise, the response wakes `cx`.
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_responds_or_closes
            ),
            eventually(RespondedOrClosed)
        )
    )]
    fn poll_response(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<TaskResponse, BrokenConnectionError>> {
        // A custom waker can run code on clone or drop. Declare it before
        // the guard so neither callback runs under the slot mutex.
        let next = cx.waker().clone();
        let mut state = lock_state(self.slot);
        if let SlotState::Waiting(waker) = &mut *state {
            let old = waker.replace(next);
            drop(state);
            drop(old);
            return Poll::Pending;
        }
        // This stream owns the slot. Only it can make the slot `Free` or
        // `Orphaned`, so the state is `Ready` if it is not `Waiting`.
        let SlotState::Ready(response) = std::mem::take(&mut *state) else {
            return Poll::Ready(Err(
                BrokenConnectionErrorKind::UnexpectedStreamId(self.id).into()
            ));
        };
        Poll::Ready(response)
    }

    /// Releases the stream id once its response is taken.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn release(mut self) {
        // Disarm cancellation before publishing the free bit. This slot
        // can belong to a new request immediately after release.
        self.released = true;
        self.streams.release(self.id);
    }
}

impl Drop for AllocatedStream<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop(&mut self) {
        if self.released {
            return;
        }
        let mut state = lock_state(self.slot);
        // A discarded waker can reenter this connection on its last drop.
        // Finish the transition and unlock before dropping the old contents.
        let previous = std::mem::take(&mut *state);
        if needs_orphan_tracking(&previous) {
            // The reader releases the stream id when the response arrives.
            *state = SlotState::Orphaned;
            lock_state(&self.streams.orphans).insert(self.id);
            // Never invoke a wake callback with either mutex held.
            drop(state);
            self.streams.notify_orphan();
        } else {
            drop(state);
            self.streams.release(self.id);
        }
        drop(previous);
    }
}

// Cancellations are recorded under one mutex in monotonic clock order.
// Link entries by stream id so any late response can unlink its entry
// without scanning the queue or leaving stale entries behind on id reuse.
struct Orphan {
    since: Instant,
    previous: Option<i16>,
    next: Option<i16>,
}

struct OrphanageTracker {
    orphans: HashMap<i16, Orphan>,
    oldest: Option<i16>,
    newest: Option<i16>,
}

impl OrphanageTracker {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new() -> Self {
        Self {
            orphans: HashMap::new(),
            oldest: None,
            newest: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn oldest_time(&self) -> Option<Instant> {
        Some(self.orphans.get(&self.oldest?)?.since)
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn insert(&mut self, stream_id: i16) {
        // Repeated cancellation cannot extend a reservation's lifetime.
        if self.orphans.contains_key(&stream_id) {
            return;
        }
        self.orphans.insert(
            stream_id,
            Orphan {
                since: Instant::now(),
                previous: self.newest,
                next: None,
            },
        );
        if let Some(last) = self.newest.and_then(|id| self.orphans.get_mut(&id)) {
            last.next = Some(stream_id);
        } else {
            self.oldest = Some(stream_id);
        }
        self.newest = Some(stream_id);
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn remove(&mut self, stream_id: i16) {
        let Some(entry) = self.orphans.remove(&stream_id) else {
            return;
        };
        if let Some(previous) = entry.previous.and_then(|id| self.orphans.get_mut(&id)) {
            previous.next = entry.next;
        } else {
            self.oldest = entry.next;
        }
        if let Some(next) = entry.next.and_then(|id| self.orphans.get_mut(&id)) {
            next.previous = entry.previous;
        } else {
            self.newest = entry.previous;
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn orphans_older_than(&self, age: std::time::Duration) -> usize {
        let Some(cutoff) = Instant::now().checked_sub(age) else {
            return 0;
        };
        // Only visit the expired prefix and its immediate successor.
        std::iter::successors(self.oldest, |id| self.orphans.get(id)?.next)
            .take(self.orphans.len())
            .take_while(|id| {
                self.orphans
                    .get(id)
                    .is_some_and(|entry| entry.since <= cutoff)
            })
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::{ResponseFuture, StreamSlots, TaskResponse};
    use crate::errors::BrokenConnectionErrorKind;
    use crate::frame::request::options::Options;
    use crate::frame::response::ResponseOpcode;
    use crate::frame::{FrameParams, SerializedRequest};
    use crate::test_utils::setup_tracing;
    use bytes::Bytes;
    use std::task::{Context, Poll, Waker};
    use tokio::sync::mpsc;

    pub(super) mod allocation;
    mod orphan_expiry;
    mod stale_responses;

    fn task_response(body: Bytes) -> TaskResponse {
        TaskResponse {
            params: FrameParams::default(),
            opcode: ResponseOpcode::Result,
            body,
        }
    }

    /// Takes the place of the router's submit channel.
    struct SubmitChannel {
        sender: mpsc::Sender<SerializedRequest>,
        receiver: mpsc::Receiver<SerializedRequest>,
    }

    impl SubmitChannel {
        fn new() -> Self {
            let (sender, receiver) = mpsc::channel(1);
            Self { sender, receiver }
        }

        /// Submits a request, and checks that it was sent on stream `id`.
        fn submit<'a>(&mut self, streams: &'a StreamSlots, id: i16) -> ResponseFuture<'a> {
            let request = SerializedRequest::make(&Options, None, false).unwrap();
            let response = streams
                .submit(self.sender.try_reserve().unwrap(), request)
                .unwrap();
            let frame = self.receiver.try_recv().unwrap();
            assert_eq!(frame.get_data()[2..4], id.to_be_bytes());
            response
        }
    }

    #[test]
    fn stream_slots_id_and_release_select_the_same_bit() {
        for id in 0..super::MAX_IN_FLIGHT_REQUESTS {
            let block = id / super::BLOCK_BITS;
            let offset = (id % super::BLOCK_BITS) as u32;
            let bit = super::stream_mask(offset);
            let previous = (block * super::BLOCK_BITS) as i16 + bit.trailing_zeros() as i16;
            assert_eq!(super::stream_id(block, offset), previous);
            assert_eq!(previous as usize, id);
            assert_eq!(bit, 1u64 << (id % super::BLOCK_BITS));
            assert!(bit.is_power_of_two());
        }
    }

    #[test]
    fn stream_slots_atomic_claim_and_release_match_bitmap_operations() {
        use std::sync::atomic::{AtomicU64, Ordering};

        for index in 0..64 {
            let bit = 1u64 << index;
            for initial in [0, bit, !bit, u64::MAX, 0xaaaa_aaaa_aaaa_aaaa] {
                let word = AtomicU64::new(initial);
                let previous = super::claim_bit(&word, bit);
                assert_eq!(previous, initial);
                assert_eq!(super::won_claim(previous, bit), initial & bit == 0);
                assert!(!super::won_claim(super::claim_bit(&word, bit), bit));
                assert_eq!(super::clear_bit(&word, !bit), initial | bit);
                assert_eq!(word.load(Ordering::Relaxed), initial & !bit);
                assert!(super::won_claim(super::claim_bit(&word, bit), bit));
            }
        }
    }

    #[test]
    fn allocation_exhausts_and_reuses_exactly_the_completed_id() {
        let streams = StreamSlots::new();
        let mut owners = (0..super::MAX_IN_FLIGHT_REQUESTS)
            .map(|id| {
                let stream = streams.allocate().unwrap();
                assert_eq!(stream.id, id as i16);
                stream
            })
            .collect::<Vec<_>>();
        assert!(streams.allocate().is_none());
        for id in [0, 63, 64, 127, 128, 16384, 32767] {
            let owner = owners.swap_remove(owners.iter().position(|s| s.id == id).unwrap());
            drop(owner);
            assert!(streams.allocate().is_none());
            assert!(streams.complete(id, task_response(Bytes::new())));
            assert!(!streams.complete(id, task_response(Bytes::new())));
            let next = streams.allocate().unwrap();
            assert_eq!(next.id, id);
            owners.push(next);
            assert!(streams.allocate().is_none());
        }
        streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        drop(owners);
        assert!(
            streams
                .used
                .iter()
                .all(|word| word.load(std::sync::atomic::Ordering::Relaxed) == 0)
        );
    }

    mod starvation;

    #[tokio::test]
    async fn stream_slots_queued_requests_wake_on_capacity_and_shutdown() {
        use super::super::{RouterGuard, RouterHandle};
        use crate::errors::InternalRequestError;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::task::Wake;

        #[derive(Default)]
        struct Signal(AtomicBool);

        impl Wake for Signal {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let (submit_channel, receiver) = mpsc::channel(1);
        let router = Arc::new(RouterHandle {
            submit_channel,
            streams: StreamSlots::new(),
            keepalive_hint: tokio::sync::Notify::new(),
            compression: std::sync::OnceLock::new(),
        });
        let mut guard = RouterGuard {
            router_handle: router.clone(),
            receiver,
        };
        let request = || SerializedRequest::make(&Options, None, false).unwrap();
        let send = || Box::pin(router.send_request(request()));
        let used = || router.streams.used[0].load(Ordering::Relaxed);
        let signal = Arc::new(Signal::default());
        let waker = Waker::from(signal.clone());
        let cx = &mut Context::from_waker(&waker);

        router.submit_channel.try_send(request()).unwrap();
        let mut cancelled = send();
        let mut live = send();
        assert!(cancelled.as_mut().poll(cx).is_pending());
        assert!(live.as_mut().poll(cx).is_pending());
        assert_eq!(used(), 0);
        drop(cancelled);
        assert!(!signal.0.swap(false, Ordering::Relaxed));
        guard.receiver.try_recv().unwrap();
        assert!(signal.0.swap(false, Ordering::Relaxed));
        assert!(live.as_mut().poll(cx).is_pending());
        assert_eq!(used(), 1);

        // Repoll with a replacement waker. Only the new one should fire.
        let replacement = Arc::new(Signal::default());
        let next = Waker::from(replacement.clone());
        assert!(
            live.as_mut()
                .poll(&mut Context::from_waker(&next))
                .is_pending()
        );
        assert!(router.streams.complete(0, task_response(Bytes::new())));
        assert!(replacement.0.load(Ordering::Relaxed));
        assert!(!signal.0.load(Ordering::Relaxed));
        assert!(matches!(live.as_mut().poll(cx), Poll::Ready(Ok(_))));
        assert_eq!(used(), 0);

        // The writer has not drained the submitted frame. Closing the
        // channel must also unblock a waiter that has no stream yet.
        let mut queued = send();
        assert!(queued.as_mut().poll(cx).is_pending());
        drop(guard);
        assert!(signal.0.load(Ordering::Relaxed));
        for mut pending in [queued, send()] {
            assert!(matches!(
                pending.as_mut().poll(cx),
                Poll::Ready(Err(InternalRequestError::BrokenConnection(_)))
            ));
        }
        assert_eq!(used(), 0);
    }

    #[tokio::test]
    async fn stream_slots_hand_over_responses() {
        setup_tracing();
        let streams = StreamSlots::new();
        let mut channel = SubmitChannel::new();
        let id_body = |id: i16| Bytes::copy_from_slice(&id.to_be_bytes());

        // 200 streams span the first three slot segments.
        let responses: Vec<_> = (0..200).map(|id| channel.submit(&streams, id)).collect();
        for id in (0..200).rev() {
            assert!(streams.complete(id, task_response(id_body(id))));
        }
        for (id, response) in (0..).zip(responses) {
            assert_eq!(response.await.unwrap().body, id_body(id));
        }

        // All stream ids were released.
        assert!(!streams.complete(0, task_response(Bytes::new())));
        assert!(!streams.complete(1000, task_response(Bytes::new())));
        let _response = channel.submit(&streams, 0);
    }

    #[tokio::test]
    async fn stream_slots_release_cancelled_and_failed_streams() {
        setup_tracing();
        let streams = StreamSlots::new();
        let mut channel = SubmitChannel::new();
        let orphan_count = || streams.orphans.lock().unwrap().orphans.len();
        let empty_response = || task_response(Bytes::new());

        // A cancelled request's stream stays allocated, as an orphan, until
        // its response arrives.
        let mut response = channel.submit(&streams, 0);
        assert!(futures::poll!(&mut response).is_pending());
        drop(response);
        assert_eq!(orphan_count(), 1);
        let other = channel.submit(&streams, 1);
        assert!(streams.complete(0, empty_response()));
        assert_eq!(orphan_count(), 0);
        assert!(streams.complete(1, empty_response()));
        other.await.unwrap();

        // A response that arrived but was not taken.
        let response = channel.submit(&streams, 0);
        assert!(streams.complete(0, empty_response()));
        drop(response);
        assert_eq!(orphan_count(), 0);

        // A request waiting when the connection breaks.
        let mut response = channel.submit(&streams, 0);
        assert!(futures::poll!(&mut response).is_pending());
        streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        assert!(response.await.is_err());
        let _response = channel.submit(&streams, 0);
    }

    #[tokio::test]
    async fn stream_slots_fail_requests_after_fail_all() {
        setup_tracing();
        let streams = StreamSlots::new();
        let mut channel = SubmitChannel::new();

        // 100 waiting requests span the first two slot segments.
        let mut waiting: Vec<_> = (0..100).map(|id| channel.submit(&streams, id)).collect();
        for response in &mut waiting {
            assert!(futures::poll!(response).is_pending());
        }
        streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        for response in waiting {
            assert!(response.await.is_err());
        }

        // A request that allocates its stream id after `fail_all` fails at once.
        // The router can be gone already, so nothing else would fail it.
        let mut late = channel.submit(&streams, 0);
        assert!(matches!(
            futures::poll!(&mut late),
            std::task::Poll::Ready(Err(_))
        ));
    }

    /// `fail_all` must not miss a request that allocates its stream id at the
    /// same time, in a slot segment that does not exist yet. See the fences in
    /// `allocate` and `fail_all`.
    ///
    /// On x86, this test does not fail without the fences: there, `OnceLock`
    /// and `Mutex` use locked instructions, and these are full fences. So,
    /// to check the fences, run it under Miri, which emulates weak memory:
    /// `cargo +nightly miri test -p scylla --lib stream_slots_fail_all_concurrent`
    #[test]
    fn stream_slots_fail_all_concurrent_with_allocate() {
        setup_tracing();
        let iterations = if cfg!(miri) { 100 } else { 1000 };
        for _ in 0..iterations {
            // A new `StreamSlots` has no segments. Thus, `allocate` creates
            // segment 0 while `fail_all` looks for segments.
            let streams = StreamSlots::new();
            // The barrier only makes the race more frequent on real hardware.
            // The two operations that follow it are not ordered.
            let start = std::sync::Barrier::new(2);
            let stream = std::thread::scope(|s| {
                s.spawn(|| {
                    start.wait();
                    streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
                });
                s.spawn(|| {
                    start.wait();
                    streams.allocate().unwrap()
                })
                .join()
                .unwrap()
            });

            // Either `allocate` saw `closed`, or `fail_all` saw the slot. In
            // both cases, the request has its error already.
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(stream.poll_response(&mut cx), Poll::Ready(Err(_))),
                "fail_all missed a request that allocated its stream id concurrently"
            );
        }
    }

    #[tokio::test]
    async fn stream_slots_reject_poll_after_completion() {
        setup_tracing();
        let streams = StreamSlots::new();
        let mut channel = SubmitChannel::new();
        let mut response = channel.submit(&streams, 0);
        assert!(streams.complete(0, task_response(Bytes::new())));
        assert!(futures::poll!(&mut response).is_ready());
        // The stream id is released, and another request can own it now.
        let mut other = channel.submit(&streams, 0);
        let Poll::Ready(Err(error)) = futures::poll!(&mut response) else {
            panic!("expected a completed response error");
        };
        assert!(matches!(
            error.downcast_ref(),
            Some(BrokenConnectionErrorKind::ResponseAlreadyTaken)
        ));
        assert!(futures::poll!(&mut other).is_pending());
        assert!(streams.complete(0, task_response(Bytes::new())));
        assert!(matches!(futures::poll!(&mut other), Poll::Ready(Ok(_))));
    }

    #[tokio::test]
    async fn duplicate_registration_keeps_the_original_permit() {
        let order = super::KeyspaceOrder::new();
        let first = order
            .acquire(super::KeyspaceRequest::Prepare)
            .await
            .unwrap();
        let next = order
            .acquire(super::KeyspaceRequest::Prepare)
            .await
            .unwrap();
        assert!(order.register(0, first));
        assert!(!order.register(0, next));
        assert_eq!(
            order.permits.available_permits(),
            super::KeyspaceOrder::CAPACITY - 1
        );
        order.received(0);
        assert_eq!(
            order.permits.available_permits(),
            super::KeyspaceOrder::CAPACITY
        );
    }

    #[test]
    fn poisoned_slot_can_still_be_completed_and_reused() {
        let streams = StreamSlots::new();
        let slot = streams.slot(0).unwrap();
        assert!(
            std::panic::catch_unwind(|| {
                let _guard = slot.lock().unwrap();
                panic!("poison slot");
            })
            .is_err()
        );
        let stream = streams.allocate().unwrap();
        assert_eq!(stream.id, 0);
        assert!(streams.complete(0, task_response(Bytes::new())));
        drop(stream);
        assert_eq!(streams.allocate().unwrap().id, 0);
    }

    #[test]
    fn invalid_slot_ids_do_not_create_segments() {
        let streams = StreamSlots::new();
        for id in [-1, i16::MIN] {
            assert!(streams.slot(id).is_none());
            assert!(!streams.complete(id, task_response(Bytes::new())));
        }
        assert!(
            streams
                .segments
                .iter()
                .all(|segment| segment.get().is_none())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn orphan_order_survives_out_of_order_responses_and_id_reuse() {
        use tokio::time::{Duration, Instant, advance};
        let mut tracker = super::OrphanageTracker::new();
        let started = Instant::now();
        let tick = Duration::from_secs(1);
        tracker.insert(i16::MAX);
        advance(tick).await;
        tracker.insert(1);
        tracker.insert(2);
        tracker.insert(3);
        tracker.insert(i16::MAX);
        assert_eq!(tracker.oldest_time(), Some(started));
        assert_eq!(tracker.orphans_older_than(tick), 1);
        tracker.remove(2);
        tracker.remove(3);
        tracker.remove(i16::MAX);
        tracker.remove(2);
        assert_eq!(tracker.oldest_time(), Some(started + tick));
        assert_eq!(tracker.orphans_older_than(tick), 0);
        advance(tick).await;
        tracker.insert(2);
        assert_eq!(tracker.orphans_older_than(tick), 1);
        tracker.remove(1);
        assert_eq!(tracker.oldest_time(), Some(started + 2 * tick));
        tracker.remove(2);
        assert_eq!(tracker.oldest_time(), None);
        assert_eq!(tracker.newest, None);
        assert!(tracker.orphans.is_empty());
    }

    #[test]
    fn orphan_age_above_clock_range_is_empty() {
        let mut orphans = super::OrphanageTracker::new();
        orphans.insert(1);
        assert_eq!(orphans.orphans_older_than(std::time::Duration::MAX), 0);
    }

    #[test]
    fn stream_slots_cancel_at_boundaries() {
        use std::sync::atomic::Ordering;
        use std::sync::{Arc, mpsc::SyncSender};
        use std::task::Wake;

        struct PausedWake(SyncSender<()>);
        impl Wake for PausedWake {
            fn wake(self: Arc<Self>) {
                self.0.send(()).unwrap();
                self.0.send(()).unwrap();
            }
        }

        let streams = StreamSlots::new();
        let mut channel = SubmitChannel::new();
        let mut prefix = Vec::new();
        for id in [63, 64, 127, 128] {
            while prefix.len() < id as usize {
                prefix.push(channel.submit(&streams, prefix.len() as i16));
            }
            let reserved = || {
                streams.used[id as usize / 64].load(Ordering::Relaxed) & (1_u64 << (id % 64)) != 0
            };

            // Drop before publication. A second request must skip this bit.
            drop(channel.submit(&streams, id));
            assert!(reserved());
            {
                let tracker = streams.orphans.lock().unwrap();
                assert_eq!(tracker.oldest, Some(id));
                assert_eq!(tracker.oldest_time(), Some(tracker.orphans[&id].since));
            }
            let neighbor = channel.submit(&streams, id + 1);
            assert!(streams.complete(id, task_response(Bytes::from_static(b"late"))));
            assert!(!reserved());
            {
                let tracker = streams.orphans.lock().unwrap();
                assert!(tracker.orphans.is_empty());
                assert!(tracker.oldest.is_none());
                assert!(tracker.newest.is_none());
            }
            assert!(streams.complete(id + 1, task_response(Bytes::new())));
            drop(neighbor);

            // Pause the old notification after publication while a new
            // generation reuses the same id and takes its own body.
            let (tx, rx) = std::sync::mpsc::sync_channel(0);
            let waker = Waker::from(Arc::new(PausedWake(tx)));
            let mut pending = channel.submit(&streams, id);
            assert!(
                std::pin::Pin::new(&mut pending)
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(waker);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    assert!(streams.complete(id, task_response(Bytes::from_static(b"old"))));
                });
                let callbacks = rx;
                callbacks.recv().unwrap();
                drop(pending);
                assert!(!reserved());
                let mut next = channel.submit(&streams, id);
                assert!(streams.complete(id, task_response(Bytes::from_static(b"new"))));
                let Poll::Ready(Ok(response)) =
                    std::pin::Pin::new(&mut next).poll(&mut Context::from_waker(Waker::noop()))
                else {
                    panic!("missing replacement response");
                };
                assert_eq!(&response.body[..], b"new");
                assert!(!reserved());
                callbacks.recv().unwrap();
            });
        }
        streams.fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        drop(prefix);
    }

    #[test]
    fn stream_slots_cancel_then_close_retains_orphan() {
        use super::super::{RouterGuard, RouterHandle};
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        let (submit_channel, receiver) = mpsc::channel(1);
        let router = Arc::new(RouterHandle {
            submit_channel,
            streams: StreamSlots::new(),
            keepalive_hint: tokio::sync::Notify::new(),
            compression: std::sync::OnceLock::new(),
        });
        let mut guard = RouterGuard {
            router_handle: router.clone(),
            receiver,
        };
        let request = SerializedRequest::make(&Options, None, false).unwrap();
        let mut future = Box::pin(router.send_request(request));
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(future);
        guard.receiver.try_recv().unwrap();
        let request = SerializedRequest::make(&Options, None, false).unwrap();
        let mut second = Box::pin(router.send_request(request));
        assert!(
            second
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        drop(second);
        drop(guard);
        assert!(router.submit_channel.is_closed());
        assert_eq!(router.streams.used[0].load(Ordering::Relaxed), 3);
        // Retain orphan 0 until teardown. A matching late completion can
        // still retire orphan 1 if the reader already has the response.
        assert!(router.streams.complete(1, task_response(Bytes::new())));
        assert_eq!(router.streams.used[0].load(Ordering::Relaxed), 1);
        assert!(
            router
                .streams
                .orphans
                .lock()
                .unwrap()
                .orphans
                .contains_key(&0)
        );
        let failed = router.streams.allocate().unwrap();
        assert_eq!(failed.id, 1);
        drop(failed);
        let storage = Arc::downgrade(&router);
        drop(router);
        assert!(storage.upgrade().is_none());
    }

    mod runtime_trust;
}

#[cfg(test)]
mod termination;
