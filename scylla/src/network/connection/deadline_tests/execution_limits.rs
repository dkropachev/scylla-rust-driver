//! Exercise request-local limits around the production runner.

use super::*;
use crate::client::session::ExecutionLimits;
use crate::client::session_builder::SessionBuilder;
use crate::errors::DbError;
use crate::policies::retry::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};
use crate::test_utils::setup_tracing;
use std::cell::Cell;

#[derive(Debug)]
struct Retry;

impl RetryPolicy for Retry {
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(Self)
    }
}

impl RetrySession for Retry {
    fn decide_should_retry(&mut self, _: RequestInfo<'_>) -> RetryDecision {
        RetryDecision::RetrySameTarget(None)
    }

    fn reset(&mut self) {
        panic!("unexpected policy reset");
    }
}

#[test]
fn builder_replaces_independent_limits_and_disabled_defaults() {
    setup_tracing();
    let builder = SessionBuilder::new();
    let limits = builder.config.execution_limits;
    assert!(limits.max_retries.is_none());
    assert!(limits.max_request_duration.is_none());
    assert!(limits.orphan_lifetime.is_none());
    let unlimited = limits.attempts();
    for _ in 0..128 {
        assert!(unlimited.admit());
    }

    let builder = builder.execution_limits(ExecutionLimits {
        max_retries: Some(u32::MAX),
        max_request_duration: Some(LIMIT),
        orphan_lifetime: Some(Duration::ZERO),
    });
    let limits = builder.config.execution_limits;
    assert_eq!(limits.orphan_lifetime, Some(Duration::ZERO));
    assert_eq!(limits.max_request_duration, Some(LIMIT));
    assert!(limits.attempts().admit());
    let limits = builder
        .execution_limits(ExecutionLimits {
            max_retries: Some(0),
            ..Default::default()
        })
        .config
        .execution_limits;
    assert!(limits.orphan_lifetime.is_none());
    assert!(limits.max_request_duration.is_none());
    let original = limits.attempts();
    let other = original.clone();
    assert!(other.admit());
    assert!(!original.admit());
    assert!(limits.attempts().admit());
}

#[tokio::test(start_paused = true)]
async fn one_outer_timer_spans_preparation_runner_and_postprocessing() {
    setup_tracing();
    let limits = ExecutionLimits {
        max_request_duration: Some(LIMIT),
        ..Default::default()
    };
    let before = tokio::time::Instant::now();
    let result = limits
        .run(
            async {
                tokio::time::sleep(LIMIT / 3).await;
                tokio::time::timeout(LIMIT, tokio::time::sleep(LIMIT / 3))
                    .await
                    .unwrap();
                tokio::time::sleep(LIMIT).await;
                Ok(())
            },
            RequestError::RequestTimeout,
        )
        .await;
    assert!(matches!(result, Err(RequestError::RequestTimeout(LIMIT))));
    assert_eq!(before.elapsed(), LIMIT);
    let zero = ExecutionLimits {
        max_request_duration: Some(Duration::ZERO),
        ..Default::default()
    };
    assert_eq!(
        zero.run(async { Ok(7) }, RequestError::RequestTimeout)
            .await
            .unwrap(),
        7
    );
    assert!(matches!(
        zero.run(
            std::future::pending::<Result<(), _>>(),
            RequestError::RequestTimeout
        )
        .await,
        Err(RequestError::RequestTimeout(Duration::ZERO))
    ));
}

#[tokio::test(start_paused = true)]
async fn ready_retries_and_speculation_share_one_nonrefundable_budget() {
    setup_tracing();
    let mut statement = Statement::new("SELECT x FROM ks.t");
    statement.set_is_idempotent(true);
    let profile = ExecutionProfile::builder()
        .request_timeout(None)
        .retry_policy(Arc::new(Retry))
        .speculative_execution_policy(Some(Arc::new(SimpleSpeculativeExecutionPolicy {
            max_retry_count: 1,
            retry_interval: LIMIT,
        })))
        .build();
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let span = RequestSpan::new_query(&statement.contents);
    let (connection, _rx) = fixture();
    for limit in [0, 1, 2, 33] {
        let limits = ExecutionLimits {
            max_retries: Some(limit),
            ..Default::default()
        };
        let mut plan = (0..3).map(|_| SingleConnectionTarget::new(connection.clone()));
        let count = Cell::new(0);
        let original = Notify::new();
        let request = Request {
            attempts: limits.attempts(),
            params: RequestExecutionParams::new_for_session_apis(
                &statement.config,
                &profile.0,
                &metrics,
                RequestPaging::Unpaged,
            ),
            routing_info: RoutingInfo::default(),
            span: &span,
            run_once: async |_, _, _| {
                let n = count.get() + 1;
                count.set(n);
                assert!(n <= limit + 1);
                if n == 1 {
                    original.notified().await;
                }
                Err(RequestAttemptError::DbError(
                    DbError::Overloaded,
                    n.to_string(),
                ))
            },
        };
        let mut running = Box::pin(request.run_request_no_side_effects(&mut plan));
        assert!(poll!(&mut running).is_pending());
        advance(LIMIT).await;
        for _ in 0..3 {
            assert!(poll!(&mut running).is_pending());
        }
        assert_eq!(count.get(), limit + 1);
        original.notify_one();
        assert!(matches!(running.await, Err(RequestError::LastAttemptError(
            RequestAttemptError::DbError(DbError::Overloaded, reason)
        )) if reason == "1"));
        assert!(!request.attempts.admit());
    }
}

#[tokio::test(start_paused = true)]
async fn silent_peer_cannot_keep_the_abandoned_connection_alive() {
    use tokio::io::AsyncReadExt;

    setup_tracing();
    let limits = ExecutionLimits {
        max_request_duration: Some(LIMIT),
        max_retries: Some(0),
        orphan_lifetime: Some(LIMIT),
    };
    let (io, mut peer) = tokio::io::duplex(1024);
    let (connection, errors) = Connection::new_with_transport(
        io,
        "127.0.0.1:9042".parse().unwrap(),
        HostConnectionConfig {
            orphan_lifetime: limits.orphan_lifetime,
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    let connection = Arc::new(connection);
    let statement = Statement::new("SELECT x FROM ks.t");
    let profile = ExecutionProfile::builder().request_timeout(None).build();
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let span = RequestSpan::new_query(&statement.contents);
    let request = Request {
        attempts: limits.attempts(),
        params: RequestExecutionParams::new_for_session_apis(
            &statement.config,
            &profile.0,
            &metrics,
            RequestPaging::Unpaged,
        ),
        routing_info: RoutingInfo::default(),
        span: &span,
        run_once: async |conn: Arc<Connection>, consistency, _| {
            conn.query_raw_with_consistency(
                &statement,
                consistency,
                None,
                None,
                PagingState::start(),
            )
            .await
            .and_then(QueryResponse::into_non_error_query_response)
        },
    };
    let mut plan = std::iter::once(SingleConnectionTarget::new(connection.clone()));
    let mut running = Box::pin(limits.run(
        request.run_request_no_side_effects(&mut plan),
        RequestError::RequestTimeout,
    ));
    assert!(poll!(&mut running).is_pending());
    let mut header = [0; 9];
    peer.read_exact(&mut header).await.unwrap();
    assert_eq!(header[4], 7); // QUERY
    advance(LIMIT).await;
    assert!(matches!(
        running.await,
        Err(RequestError::RequestTimeout(LIMIT))
    ));
    advance(LIMIT).await;
    let error = tokio::time::timeout(Duration::from_secs(1), errors)
        .await
        .unwrap()
        .unwrap();
    let ConnectionError::BrokenConnection(reason) = error else {
        panic!("expected the orphan monitor to close the connection");
    };
    assert!(matches!(
        reason.downcast_ref::<BrokenConnectionErrorKind>(),
        Some(BrokenConnectionErrorKind::OrphanLifetimeExceeded(LIMIT))
    ));
    assert_eq!(connection.router_handle.streams.old_orphans_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn retry_uses_the_original_deadline_and_a_ready_failure_wins_the_tie() {
    setup_tracing();
    let (connection, _queue) = fixture();
    let statement = Statement::new("SELECT x FROM ks.t");
    let profile = ExecutionProfile::builder()
        .request_timeout(None)
        .retry_policy(Arc::new(Retry))
        .build();
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let span = RequestSpan::new_query(&statement.contents);
    let limits = ExecutionLimits {
        max_request_duration: Some(LIMIT),
        max_retries: Some(1),
        ..Default::default()
    };

    for second_delay in [LIMIT, LIMIT / 2] {
        let mut plan = std::iter::once(SingleConnectionTarget::new(connection.clone()));
        let count = Cell::new(0);
        let request = Request {
            attempts: limits.attempts(),
            params: RequestExecutionParams::new_for_session_apis(
                &statement.config,
                &profile.0,
                &metrics,
                RequestPaging::Unpaged,
            ),
            routing_info: RoutingInfo::default(),
            span: &span,
            run_once: async |_, _, _| {
                let attempt = count.get() + 1;
                count.set(attempt);
                assert!(attempt <= 2);
                tokio::time::sleep(if attempt == 1 {
                    LIMIT / 2
                } else {
                    second_delay
                })
                .await;
                Err(RequestAttemptError::DbError(
                    DbError::Overloaded,
                    attempt.to_string(),
                ))
            },
        };
        let start = tokio::time::Instant::now();
        let outcome = limits
            .run(
                request.run_request_no_side_effects(&mut plan),
                RequestError::RequestTimeout,
            )
            .await;
        assert_eq!(count.get(), 2);
        assert_eq!(start.elapsed(), LIMIT);
        if second_delay == LIMIT {
            assert!(matches!(outcome, Err(RequestError::RequestTimeout(LIMIT))));
        } else {
            assert!(matches!(
                outcome,
                Err(RequestError::LastAttemptError(RequestAttemptError::DbError(
                    DbError::Overloaded, reason
                ))) if reason == "2"
            ));
        }
    }
}

#[tokio::test]
#[ignore = "manual timing of one ready request without transport or orphan cleanup"]
async fn measure_ready_execution_limits() {
    use std::hint::black_box;

    setup_tracing();
    for (label, limits) in [
        ("disabled", ExecutionLimits::default()),
        (
            "retries",
            ExecutionLimits {
                max_retries: Some(1),
                ..Default::default()
            },
        ),
        (
            "duration",
            ExecutionLimits {
                max_request_duration: Some(LIMIT),
                ..Default::default()
            },
        ),
        (
            "both",
            ExecutionLimits {
                max_request_duration: Some(LIMIT),
                max_retries: Some(1),
                ..Default::default()
            },
        ),
    ] {
        const SAMPLES: u32 = 50_000;
        let mut timings = [Duration::ZERO; 7];
        for sample in &mut timings {
            let start = std::time::Instant::now();
            for _ in 0..SAMPLES {
                let limits = black_box(limits);
                let admitted = limits
                    .run(
                        async {
                            let attempts = limits.attempts();
                            Ok(black_box(attempts.clone()).admit())
                        },
                        RequestError::RequestTimeout,
                    )
                    .await
                    .unwrap();
                assert!(admitted);
            }
            *sample = start.elapsed() / SAMPLES;
        }
        timings.sort_unstable();
        eprintln!("{label}: {:?} per ready request (median)", timings[3]);
    }
}
