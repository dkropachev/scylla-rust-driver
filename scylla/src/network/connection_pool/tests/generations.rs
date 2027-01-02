//! Script real OPTIONS, STARTUP and disconnects. In the race tests, drive
//! the worker's event handlers by hand so a late callback stays late.
use super::*;
use crate::errors::ConnectionPoolError;
use crate::network::connection_pool::PoolSize;
use crate::utils::background_tasks::TaskHandle;
use std::num::NonZeroUsize;
use tokio::time::timeout;

fn layout(shard: u16, count: u16) -> ShardInfo {
    ShardInfo::new(shard, ShardCount::new(count).unwrap(), 12).unwrap()
}

// Use the production snapshot, including publication on refiller drop.
// The test owns the refiller, so this handle has no background work.
fn observe(refiller: &PoolRefiller) -> NodeConnectionPool {
    NodeConnectionPool {
        conns: refiller.get_shared_connections(),
        use_keyspace_request_sender: mpsc::channel(1).0,
        _refiller_handle: Arc::new(TaskHandle::untracked(tokio::spawn(async {}))),
        pool_updated_notify: refiller.pool_updated_notify.clone(),
        refill_now_notify: refiller.refill_now_notify.clone(),
        endpoint: refiller.endpoint.clone(),
    }
}

async fn admit(worker: &mut PoolRefiller) {
    worker.start_opening_connection(None);
    let event = worker.ready_connections.next().await.unwrap();
    assert!(event.result.is_ok());
    worker.handle_ready_connection(event);
}

#[tokio::test]
async fn refiller_drop_wakes_every_live_initialization_waiter() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};

    #[derive(Default)]
    struct WakeFlag(AtomicBool);
    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let worker = mock_pool_refiller();
    let pool = observe(&worker);
    let mut waiters = Vec::new();
    for _ in 0..3 {
        let flag = Arc::<WakeFlag>::default();
        let waker = Waker::from(flag.clone());
        let mut wait = Box::pin(pool.wait_until_initialized());
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        waiters.push((flag, wait));
    }
    let (cancelled, wait) = waiters.remove(1);
    drop(wait);
    // The cancelled waiter must release its registration. Ignore spurious
    // wakes during polling or cancellation and observe the shutdown itself.
    assert_eq!(Arc::strong_count(&cancelled), 1);
    for (flag, _) in &waiters {
        flag.0.store(false, Ordering::Relaxed);
    }
    assert_matches!(
        pool.random_connection().err(),
        Some(ConnectionPoolError::Initializing)
    );
    drop(worker);
    for (flag, wait) in waiters {
        assert!(flag.0.load(Ordering::Relaxed));
        assert!(wait.now_or_never().is_some());
    }
    assert!(pool.wait_until_initialized().now_or_never().is_some());
    assert_matches!(
        pool.random_connection().err(),
        Some(ConnectionPoolError::Closed(_))
    );
}

#[tokio::test]
async fn maximum_reconnect_delay_keeps_the_broken_pool_cancellable() {
    timeout(Duration::from_secs(10), async {
        let (mut peer, address) = start_simulated_node(layout(0, 1)).await;
        // Fail the first OPTIONS exchange so the worker must schedule a refill.
        peer.running_nodes[0].change_request_rules(Some(vec![RequestRule(
            Condition::RequestOpcode(RequestOpcode::Options),
            RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                ResponseFrame::forged_ready(frame.params)
            })),
        )]));
        let config = ConnectionConfig::default();
        let reconnect = ExponentialReconnectPolicy::new()
            .with_backoff_limits(Duration::MAX, Duration::MAX)
            .unwrap()
            .with_jitter_range(1.0..=1.0)
            .unwrap();
        let pool = NodeConnectionPool::new(
            address,
            &config,
            &PoolConfig {
                reconnect_policy: Arc::new(reconnect),
                ..Default::default()
            },
            None,
            None,
            mpsc::channel(1).0,
            Metrics::new().unwrap(),
        );
        pool.wait_until_initialized().await;
        // A keyspace change on an empty pool completes without a wire request.
        // It can only succeed if the worker remains responsive during backoff.
        pool.use_keyspace(VerifiedKeyspaceName::new("ks".to_owned(), false).unwrap())
            .await
            .unwrap();
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        config.background_tasks.stop_all().await;
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Closed(_))
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn maximum_keyspace_timeout_allows_a_pending_switch_to_be_cancelled() {
    let (_peer, address) = start_simulated_node(layout(0, 1)).await;
    let mut worker = mock_pool_refiller_for(address);
    timeout(Duration::from_secs(10), admit(&mut worker))
        .await
        .unwrap();
    worker.pool_config.connection_config.connect_timeout = Duration::MAX;
    let (reply, mut result) = tokio::sync::oneshot::channel();
    worker.use_keyspace(
        VerifiedKeyspaceName::new("ks".to_owned(), false).unwrap(),
        reply,
    );
    let switch = worker.pending_keyspace_switch.as_ref().unwrap();
    assert_eq!(switch.outstanding.len(), 1);
    assert!(switch.deadline > tokio::time::Instant::now() + Duration::from_secs(3600));
    drop(worker);
    assert_matches!(
        result.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Closed)
    );
}

#[tokio::test]
async fn late_open_and_disconnect_cannot_evict_a_replacement() {
    timeout(Duration::from_secs(15), async {
        let (old_peer, old_address) = start_simulated_node(layout(0, 4)).await;
        let (new_peer, new_address) = start_simulated_node(layout(0, 3)).await;
        let mut worker = mock_pool_refiller_for(old_address);
        let pool = observe(&worker);
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Initializing)
        );
        admit(&mut worker).await;
        let old = pool.connection_for_shard(0).unwrap();

        // The two attempts run in the same batch across a route change.
        // Process the new layout first, irrespective of completion order.
        worker.start_opening_connection(None);
        *worker.endpoint.write().unwrap() = new_address;
        worker.start_opening_connection(None);
        let a = worker.ready_connections.next().await.unwrap();
        let b = worker.ready_connections.next().await.unwrap();
        let old_address = old.get_connect_address();
        let (late, fresh) =
            if a.result.as_ref().ok().unwrap().0.get_connect_address() == old_address {
                (a, b)
            } else {
                (b, a)
            };
        assert!(late.result.is_ok() && fresh.result.is_ok());
        // Delay the event until it is the last outstanding attempt.
        worker
            .ready_connections
            .push(futures::future::ready(late).boxed());
        worker.handle_ready_connection(fresh);
        assert!(!worker.need_filling());
        let replacement = pool.connection_for_shard(0).unwrap();
        assert!(!Arc::ptr_eq(&old, &replacement));
        let late = worker.ready_connections.next().await.unwrap();
        worker.handle_ready_connection(late);
        assert!(worker.need_filling());
        assert_eq!(pool.sharder().unwrap().nr_shards.get(), 3);
        assert!(Arc::ptr_eq(
            &pool.connection_for_shard(0).unwrap(),
            &replacement
        ));
        assert!(old.closed_error().is_none());

        // The checkout keeps the old generation and its error receiver live.
        // Reuse of the same shard must not transfer that error to the new one.
        let _ = old_peer.finish().await;
        let callback = worker.connection_errors.next().await.unwrap();
        let disconnected = callback.connection.upgrade().unwrap();
        assert!(Arc::ptr_eq(&disconnected, &old));
        assert!(old.closed_error().is_some());
        worker.remove_connection(&disconnected, callback.error);
        assert!(Arc::ptr_eq(
            &pool.connection_for_shard(0).unwrap(),
            &replacement
        ));
        assert!(replacement.closed_error().is_none());
        #[cfg(feature = "metrics")]
        assert_eq!(worker.metrics.get_total_connections(), 1);
        drop(worker);
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Closed(_))
        );
        let _ = new_peer.finish().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn checkout_observes_failure_before_the_disconnect_callback() {
    timeout(Duration::from_secs(15), async {
        let (a, address_a) = start_simulated_node(layout(0, 3)).await;
        let (b, address_b) = start_simulated_node(layout(1, 3)).await;
        let mut worker = mock_pool_refiller_for(address_a);
        worker.pool_config.pool_size = PoolSize::PerHost(NonZeroUsize::new(2).unwrap());
        let pool = observe(&worker);
        admit(&mut worker).await;
        let first = pool.connection_for_shard(0).unwrap();
        assert!(Arc::ptr_eq(&first, &pool.connection_for_shard(2).unwrap()));
        *worker.endpoint.write().unwrap() = address_b;
        admit(&mut worker).await;
        admit(&mut worker).await;
        assert!(worker.is_full());
        assert!(!worker.need_filling());
        assert_eq!(worker.active_connection_count(), 2);
        let second = pool.connection_for_shard(1).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));

        let _ = a.finish().await;
        let callback = loop {
            let event = worker.connection_errors.next().await.unwrap();
            // An excess connection in PerHost mode was immediately discarded.
            if event.connection.upgrade().is_some() {
                break event;
            }
        };
        assert!(first.closed_error().is_some());
        // Leave the failed connection in Ready. Every checkout must skip it.
        assert!(Arc::ptr_eq(&pool.connection_for_shard(0).unwrap(), &second));
        assert!(Arc::ptr_eq(&pool.random_connection().unwrap(), &second));
        assert!(Arc::ptr_eq(
            &pool.connection_for_shard(17).unwrap(),
            &second
        ));
        assert_eq!(pool.get_working_connections().unwrap().len(), 1);
        let _ = b.finish().await;
        while worker
            .connection_errors
            .next()
            .await
            .unwrap()
            .connection
            .upgrade()
            .is_none()
        {}
        assert!(!pool.is_connected());
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        assert_matches!(
            pool.connection_for_shard(0).err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        assert_matches!(
            pool.get_working_connections().err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        worker.remove_connection(&first, callback.error);
        assert!(worker.need_filling());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stale_keyspace_failure_releases_one_opening_without_backoff() {
    timeout(Duration::from_secs(15), async {
        let (old_peer, old_address) = start_simulated_node(layout(0, 4)).await;
        let (new_peer, new_address) = start_simulated_node(layout(0, 3)).await;
        let mut worker = mock_pool_refiller_for(old_address);
        admit(&mut worker).await;
        worker.current_keyspace = Some(VerifiedKeyspaceName::new("ks".to_owned(), false).unwrap());
        // A handshake succeeds. Its required USE is still pending when
        // a different connection reports the new layout.
        admit(&mut worker).await;
        assert_eq!(worker.ready_connections.len(), 1);
        let result = open_connection(&new_address, None, &HostConnectionConfig::default())
            .await
            .unwrap();
        worker.metrics.inc_total_connections();
        worker.handle_ready_connection(OpenedConnectionEvent {
            sharding_generation: worker.sharding_generation.clone(),
            result: Ok(result),
            requested_shard: None,
            keyspace_name: worker.current_keyspace.clone(),
        });
        assert!(!worker.need_filling());
        let _ = old_peer.finish().await;
        let event = worker.ready_connections.next().await.unwrap();
        assert!(matches!(
            event.result,
            Err(ConnectionSetupError::Keyspace(_))
        ));
        worker.handle_ready_connection(event);
        assert!(!worker.had_error_since_last_refill);
        assert!(worker.need_filling());
        assert_eq!(worker.active_connection_count(), 1);
        #[cfg(feature = "metrics")]
        assert_eq!(worker.metrics.get_total_connections(), 1);
        drop(worker);
        let _ = new_peer.finish().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn worker_recovers_and_shutdown_cancels_backoff() {
    timeout(Duration::from_secs(15), async {
        let (mut peer, address) = start_simulated_node(layout(0, 2)).await;
        let config = ConnectionConfig::default();
        // A READY instead of SUPPORTED makes the first setup fail.
        peer.running_nodes[0].change_request_rules(Some(vec![RequestRule(
            Condition::RequestOpcode(RequestOpcode::Options),
            RequestReaction::forge_response(Arc::new(|frame: RequestFrame| {
                ResponseFrame::forged_ready(frame.params)
            })),
        )]));
        let pool = NodeConnectionPool::new(
            address.clone(),
            &config,
            &PoolConfig::default(),
            None,
            None,
            mpsc::channel(1).0,
            Metrics::new().expect("valid histogram configuration"),
        );
        pool.wait_until_initialized().await;
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        peer.running_nodes[0].change_request_rules(Some(dry_mode_handshake_rules()));
        loop {
            let changed = pool.pool_updated_notify.notified();
            if pool.is_connected() {
                break;
            }
            changed.await;
        }
        let checkout = pool.random_connection().unwrap();

        // A second pool fails setup and enters a long, deterministic backoff.
        let slow = PoolConfig {
            reconnect_policy: Arc::new(
                ExponentialReconnectPolicy::new()
                    .with_backoff_limits(Duration::from_secs(60), Duration::from_secs(60))
                    .unwrap(),
            ),
            ..Default::default()
        };
        let _ = peer.finish().await;
        let waiting = NodeConnectionPool::new(
            address,
            &config,
            &slow,
            None,
            None,
            mpsc::channel(1).0,
            Metrics::new().expect("valid histogram configuration"),
        );
        waiting.wait_until_initialized().await;
        assert_matches!(
            waiting.random_connection().err(),
            Some(ConnectionPoolError::Broken { .. })
        );
        config.background_tasks.stop_all().await;
        assert!(checkout.closed_error().is_some());
        waiting.trigger_immediate_refill();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(120)).await;
        assert_matches!(
            waiting.random_connection().err(),
            Some(ConnectionPoolError::Closed(_))
        );
        assert_matches!(
            pool.random_connection().err(),
            Some(ConnectionPoolError::Closed(_))
        );
    })
    .await
    .unwrap();
}
