//! Lets a graceful shutdown of a [`Session`](crate::client::session::Session)
//! stop the background tasks of the session, and wait until they stop.

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::task::{AbortOnDropHandle, TaskTracker};

/// The background tasks of one session.
///
/// A task stops in two ways, and both abort it:
/// - Its owner drops the handle that [`spawn`](Self::spawn) returns. This
///   stops one task, for example the router of a connection that is dropped.
/// - [`stop_all`](Self::stop_all) aborts all tasks, and waits until they are gone.
///
/// The connection config holds a clone, so that pools and connections can
/// spawn their tasks here.
#[derive(Clone, Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct BackgroundTasks {
    registry: Arc<Mutex<Registry>>,
    tracker: TaskTracker,
}

/// Shows only the state and the number of tasks. The registry holds one
/// handle for each task, and a list of them is too long to be useful.
impl fmt::Debug for BackgroundTasks {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stopped = self.lock_registry().stopped;
        f.debug_struct("BackgroundTasks")
            .field("stopped", &stopped)
            .field("len", &self.tracker.len())
            .finish()
    }
}

/// The handle of a task that [`BackgroundTasks::spawn`] spawned. Dropping it
/// aborts the task.
///
/// It is empty if `spawn` was called after a stop, and did not spawn the task.
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub(crate) struct TaskHandle {
    _handle: Option<AbortOnDropHandle<()>>,
}

impl TaskHandle {
    /// Wraps the handle of a task that no `BackgroundTasks` tracks. A stop
    /// does not abort this task, but dropping the returned handle does.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn untracked(handle: JoinHandle<()>) -> Self {
        Self {
            _handle: Some(AbortOnDropHandle::new(handle)),
        }
    }
}

#[derive(Debug, Default)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
struct Registry {
    stopped: bool,
    /// Can also hold handles of tasks that ended. `push` removes them.
    handles: Vec<AbortHandle>,
}

impl Registry {
    /// Adds `handle`. If the push must reallocate `handles`, it first removes
    /// the handles of tasks that ended.
    ///
    /// Tasks end all the time, for example when a connection breaks. Without
    /// a cleanup, `handles` would grow with each connection that the session
    /// ever opened.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn push(&mut self, handle: AbortHandle) {
        if self.handles.len() == self.handles.capacity() {
            self.handles.retain(|handle| !handle.is_finished());
            // Keep at least half of the capacity free. Then the next cleanup
            // comes after at least `len` more pushes, and a cleanup that frees
            // only a few handles does not run again on the next push.
            self.handles.reserve(self.handles.len());
        }
        self.handles.push(handle);
    }
}

impl BackgroundTasks {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    // Registration can unwind while holding the mutex. Compaction removes
    // only finished tasks, and the new task has its own abort guard. The
    // remaining handles and stopped flag are still valid for shutdown.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn lock_registry(&self) -> MutexGuard<'_, Registry> {
        self.registry.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Spawns `fut` as a task that [`stop_all`](Self::stop_all) aborts, and
    /// waits for. Dropping the returned handle aborts the task.
    ///
    /// An abort drops `fut` at its next poll. If the task must do something
    /// when it stops, do it in the `Drop` of a value that `fut` owns.
    ///
    /// After a stop, this does not spawn `fut`. It drops `fut` and returns an
    /// empty handle. This is the same as an abort before the first poll, so
    /// the `Drop` of the values that `fut` owns runs, as for an abort.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn spawn<F>(&self, fut: F) -> TaskHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        // Check `stopped` and spawn under the same lock. If a task could be
        // spawned after the stop, the tracker would count it, and `stop_all`
        // would wait for it. Tasks that are spawned continuously could then
        // make `stop_all` wait forever.
        let mut registry = self.lock_registry();
        if registry.stopped {
            return TaskHandle { _handle: None };
        }
        // A bare JoinHandle would detach the task if registration unwound.
        let handle = AbortOnDropHandle::new(self.tracker.spawn(fut));
        registry.push(handle.abort_handle());
        TaskHandle {
            _handle: Some(handle),
        }
    }

    /// Runs `f` on a thread for blocking work. [`stop_all`](Self::stop_all)
    /// waits until `f` returns.
    ///
    /// An abort can not stop a blocking task that runs. Thus, the task is not
    /// in the registry, and `stop_all` does not abort it. `stop_all` waits for
    /// it through the tracker.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn spawn_blocking<F, T>(&self, f: F) -> JoinHandle<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        self.tracker.spawn_blocking(f)
    }

    /// Stops all tasks, and waits until they are gone. After this call,
    /// [`spawn`](Self::spawn) does not spawn tasks.
    ///
    /// It is safe to call this more than once, also concurrently.
    #[cpp_contracts_macros::contract(
        ensures(true),
        progress(
            assumes(
                runnable_eventually_polled,
                wake_eventually_delivered,
                peer_eventually_signals_or_drops
            ),
            eventually(Stopped)
        )
    )]
    pub(crate) async fn stop_all(&self) {
        self.stop_all_no_wait();
        self.tracker.wait().await;
    }

    /// Stops all tasks, as [`stop_all`](Self::stop_all) does, but does not
    /// wait. The tasks stop at their next poll.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub(crate) fn stop_all_no_wait(&self) {
        let handles = {
            let mut registry = self.lock_registry();
            registry.stopped = true;
            std::mem::take(&mut registry.handles)
        };
        for handle in handles {
            handle.abort();
        }
        self.tracker.close();
    }

    /// Waits until all tasks end. It does not stop them.
    #[cfg(test)]
    pub(crate) async fn wait(&self) {
        self.tracker.wait().await;
    }

    /// Returns the number of tasks that have not ended yet.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.tracker.len()
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::BackgroundTasks;

    const TEST_TIMEOUT: Duration = Duration::from_secs(1);

    #[tokio::test]
    async fn stop_all_stops_tasks() {
        let tasks = BackgroundTasks::new();
        let _handle = tasks.spawn(std::future::pending());
        assert_eq!(tasks.len(), 1);

        tokio::time::timeout(TEST_TIMEOUT, tasks.stop_all())
            .await
            .unwrap();
        assert_eq!(tasks.len(), 0);
    }

    #[tokio::test]
    async fn stop_all_waits_for_tasks_that_did_not_run_yet() {
        let tasks = BackgroundTasks::new();
        // On this single-threaded runtime, the task does not run before the
        // test yields.
        let _handle = tasks.spawn(std::future::pending());

        let mut stop_all = pin!(tasks.stop_all());
        assert!(futures::poll!(stop_all.as_mut()).is_pending());
        tokio::time::timeout(TEST_TIMEOUT, stop_all).await.unwrap();
        assert_eq!(tasks.len(), 0);
    }

    #[tokio::test]
    async fn spawn_after_stop_all_drops_the_future() {
        struct SetOnDrop(Arc<AtomicBool>);
        impl Drop for SetOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let tasks = BackgroundTasks::new();
        tokio::time::timeout(TEST_TIMEOUT, tasks.stop_all())
            .await
            .unwrap();

        let dropped = Arc::new(AtomicBool::new(false));
        let guard = SetOnDrop(Arc::clone(&dropped));
        let handle = tasks.spawn(async move {
            let _guard = guard;
            panic!("The task runs after the stop");
        });
        // A spawned task could run only after the test yields. Thus, the
        // flag below shows that `spawn` dropped the future itself.
        assert!(handle._handle.is_none());
        assert!(dropped.load(Ordering::Relaxed));
        assert_eq!(tasks.len(), 0);
    }

    #[tokio::test]
    async fn handles_of_ended_tasks_are_removed() {
        let tasks = BackgroundTasks::new();
        for _ in 0..1000 {
            let handle = tasks.spawn(async {});
            handle._handle.unwrap().await.unwrap();
        }
        assert!(tasks.registry.lock().unwrap().handles.len() <= 64);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unwind_after_registration_aborts_before_first_poll() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        use std::sync::atomic::AtomicUsize;

        struct Resource(Arc<AtomicUsize>);
        impl Drop for Resource {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let tasks = BackgroundTasks::new();
        let polled = Arc::new(AtomicBool::new(false));
        let drops = Arc::new(AtomicUsize::new(0));
        let resource = Resource(Arc::clone(&drops));
        let started = Arc::clone(&polled);
        // No yield between registration and unwinding. Destruction of the
        // local handle must abort the task without relying on stop_all.
        let failure = catch_unwind(AssertUnwindSafe(|| {
            let _handle = tasks.spawn(async move {
                let _resource = resource;
                started.store(true, Ordering::Relaxed);
                std::future::pending::<()>().await;
            });
            assert_eq!(tasks.len(), 1);
            panic!("caller failed after registration");
        }));
        assert_eq!(
            failure.unwrap_err().downcast_ref::<&str>(),
            Some(&"caller failed after registration")
        );
        // Closing the tracker only enables observation of the final drop.
        tasks.tracker.close();
        tokio::time::timeout(TEST_TIMEOUT, tasks.wait())
            .await
            .unwrap();
        assert_eq!(tasks.len(), 0);
        assert!(!polled.load(Ordering::Relaxed));
        assert_eq!(drops.load(Ordering::Relaxed), 1);
    }
}
