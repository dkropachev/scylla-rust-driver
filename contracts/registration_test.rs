// Appended only to the isolated copy of background_tasks.rs.
#[tokio::test(flavor = "current_thread")]
async fn registration_unwind() {
    use std::future::pending;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::time::Duration;

    let tasks = BackgroundTasks::new();
    // Keep the first handle alive. Only registry shutdown can stop this task.
    let prior = tasks.spawn(pending());
    let (started, polled) = tokio::sync::oneshot::channel();
    let failure = catch_unwind(AssertUnwindSafe(|| {
        tasks.spawn(async move {
            let _ = started.send(());
            pending().await
        })
    }));
    assert_eq!(
        failure.unwrap_err().downcast_ref::<&str>(),
        Some(&"fault inside Registry::push")
    );
    assert!(tasks.registry.is_poisoned());

    // The first yield is after unwind. Cancellation drops the unsent sender,
    // whereas a detached task sends immediately. Shutdown cannot mask a leak.
    assert!(polled.await.is_err(), "registration detached the task");
    assert_eq!(tasks.len(), 1);

    tokio::time::timeout(Duration::from_secs(1), tasks.stop_all())
        .await
        .expect("failed to abort the prior task");
    assert_eq!(tasks.len(), 0);
    assert!(tasks.spawn(pending())._handle.is_none());
    tasks.stop_all().await;
    drop(prior);
}
