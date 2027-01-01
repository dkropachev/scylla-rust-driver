//! Observe the attempt parameters on the wire before each retry decision.

use super::*;
use crate::frame::types::read_long_string;
use crate::policies::retry::{DowngradingConsistencyRetryPolicy, FallthroughRetryPolicy};
use std::task::Poll;

const WRITE: &str = "INSERT INTO ks.t (id) VALUES (1)";

fn next_query(
    queue: &mut mpsc::Receiver<SerializedRequest>,
    regular: Consistency,
    serial: Option<SerialConsistency>,
) -> i16 {
    let frame = queue.try_recv().unwrap();
    let data = frame.get_data();
    let mut body = &data[9..];
    assert_eq!(read_long_string(&mut body).unwrap(), WRITE);
    let mut expected = (regular as u16).to_be_bytes().to_vec();
    expected.push(if serial.is_some() { 0x10 } else { 0 });
    if let Some(level) = serial {
        expected.extend((level as u16).to_be_bytes());
    }
    assert_eq!(body, expected);
    i16::from_be_bytes(data[2..4].try_into().unwrap())
}

fn write_timeout(conn: &Connection, id: i16, consistency: Consistency, kind: &str, received: i32) {
    // ERROR 0x1100, empty message, request CL, received and required replies.
    let mut body = vec![0, 0, 0x11, 0, 0, 0];
    body.extend((consistency as u16).to_be_bytes());
    body.extend(received.to_be_bytes());
    let required: i32 = match consistency {
        Consistency::All => 3,
        Consistency::Two => 2,
        _ => unreachable!(),
    };
    body.extend(required.to_be_bytes());
    body.extend(u16::try_from(kind.len()).unwrap().to_be_bytes());
    body.extend(kind.as_bytes());
    assert!(conn.router_handle.streams.complete(
        id,
        TaskResponse {
            params: FrameParams::default(),
            opcode: ResponseOpcode::Error,
            body: Bytes::from(body),
        },
    ));
}

#[tokio::test(start_paused = true)]
async fn partial_write_obeys_the_statement_policy_and_its_single_allowance() {
    crate::test_utils::setup_tracing();
    for (kind, received, retry, ignore) in [
        ("SIMPLE", 1, None, true),
        ("BATCH", 1, None, true),
        ("SIMPLE", 0, None, false),
        ("COUNTER", 2, None, false),
        ("UNLOGGED_BATCH", 2, Some(Consistency::Two), false),
        ("BATCH_LOG", 1, Some(Consistency::All), false),
    ] {
        for idempotent in [true, false] {
            let (conn, mut queue) = fixture();
            let mut statement = Statement::new(WRITE);
            statement.set_retry_policy(Some(Arc::new(DowngradingConsistencyRetryPolicy::new())));
            statement.set_is_idempotent(idempotent);
            statement.set_consistency(Consistency::All);
            statement.set_serial_consistency(None);
            let profile = ExecutionProfile::builder()
                .retry_policy(Arc::new(FallthroughRetryPolicy))
                .serial_consistency(Some(SerialConsistency::LocalSerial))
                .consistency(Consistency::One)
                .build();
            let plan = std::iter::once(SingleConnectionTarget::new(conn.clone()));
            let mut request = Box::pin(run_with_plan(statement, profile, plan));
            assert!(poll!(&mut request).is_pending());
            let stream = next_query(&mut queue, Consistency::All, None);
            write_timeout(&conn, stream, Consistency::All, kind, received);
            if let Some(level) = retry.filter(|_| idempotent) {
                assert!(poll!(&mut request).is_pending());
                let stream = next_query(&mut queue, level, None);
                // The first decision spent the allowance. The same policy
                // must now propagate even a normally ignorable write timeout.
                write_timeout(&conn, stream, level, "SIMPLE", 1);
            }
            if ignore && idempotent {
                assert!(matches!(poll!(&mut request), Poll::Ready(Ok(()))));
            } else {
                assert!(matches!(
                    poll!(&mut request),
                    Poll::Ready(Err(RequestError::LastAttemptError(
                        RequestAttemptError::DbError(DbError::WriteTimeout { .. }, _)
                    )))
                ));
            }
            assert!(queue.try_recv().is_err());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn lost_reply_can_advance_the_target_but_cannot_clear_the_serial_phase() {
    crate::test_utils::setup_tracing();
    for idempotent in [true, false] {
        let (first, mut queue) = fixture();
        let (second, mut retry) = fixture();
        let mut statement = Statement::new(WRITE);
        statement.set_is_idempotent(idempotent);
        let serial = Some(SerialConsistency::LocalSerial);
        let profile = ExecutionProfile::builder()
            .retry_policy(Arc::new(DowngradingConsistencyRetryPolicy::new()))
            .serial_consistency(serial)
            .consistency(Consistency::EachQuorum)
            .build();
        let plan = [first.clone(), second.clone()]
            .into_iter()
            .map(SingleConnectionTarget::new);
        let mut request = Box::pin(run_with_plan(statement, profile, plan));
        assert!(poll!(&mut request).is_pending());
        next_query(&mut queue, Consistency::EachQuorum, serial);
        first
            .router_handle
            .streams
            .fail_all(&BrokenConnectionErrorKind::ChannelError.into());
        if idempotent {
            assert!(poll!(&mut request).is_pending());
            let stream = next_query(&mut retry, Consistency::EachQuorum, serial);
            reply(&second, stream);
            assert!(matches!(poll!(&mut request), Poll::Ready(Ok(()))));
        } else {
            assert!(matches!(
                poll!(&mut request),
                Poll::Ready(Err(RequestError::LastAttemptError(
                    RequestAttemptError::BrokenConnectionError(_)
                )))
            ));
        }
        assert!(queue.try_recv().is_err() && retry.try_recv().is_err());
    }
}

fn speculative_profile() -> ExecutionProfile {
    ExecutionProfile::builder()
        .request_timeout(Some(LIMIT))
        .retry_policy(Arc::new(DowngradingConsistencyRetryPolicy::new()))
        .speculative_execution_policy(Some(Arc::new(SimpleSpeculativeExecutionPolicy {
            max_retry_count: 1,
            retry_interval: LIMIT / 2,
        })))
        .build()
}

#[tokio::test(start_paused = true)]
async fn speculative_fibers_keep_separate_allowances_and_consistency() {
    crate::test_utils::setup_tracing();
    let (original, mut initial_queue) = fixture();
    let (speculative, mut other_queue) = fixture();
    let serial = Some(SerialConsistency::LocalSerial);
    let mut statement = Statement::new(WRITE);
    statement.set_is_idempotent(true);
    statement.set_consistency(Consistency::All);
    statement.set_serial_consistency(serial);
    let profile = speculative_profile();
    let plan = [original.clone(), speculative.clone()]
        .into_iter()
        .map(SingleConnectionTarget::new);
    let mut request = Box::pin(run_with_plan(statement, profile, plan));
    assert!(poll!(&mut request).is_pending());
    let first = next_query(&mut initial_queue, Consistency::All, serial);
    write_timeout(&original, first, Consistency::All, "UNLOGGED_BATCH", 2);
    assert!(poll!(&mut request).is_pending());
    let first_retry = next_query(&mut initial_queue, Consistency::Two, serial);
    assert!(other_queue.try_recv().is_err());

    // The other fiber starts while the downgraded attempt is still pending.
    advance(LIMIT / 2).await;
    assert!(poll!(&mut request).is_pending());
    let second = next_query(&mut other_queue, Consistency::All, serial);
    write_timeout(&speculative, second, Consistency::All, "BATCH_LOG", 1);
    assert!(poll!(&mut request).is_pending());
    let second_retry = next_query(&mut other_queue, Consistency::All, serial);

    // Both fibers spent their own allowance. Neither can try a third time.
    write_timeout(&original, first_retry, Consistency::Two, "BATCH_LOG", 1);
    assert!(poll!(&mut request).is_pending());
    write_timeout(&speculative, second_retry, Consistency::All, "BATCH_LOG", 1);
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(RequestError::LastAttemptError(
            RequestAttemptError::DbError(DbError::WriteTimeout { .. }, _)
        )))
    ));
    assert!(initial_queue.try_recv().is_err() && other_queue.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn non_idempotent_write_rejects_speculation_and_downgrade() {
    crate::test_utils::setup_tracing();
    let (conn, mut queue) = fixture();
    let mut statement = Statement::new(WRITE);
    statement.set_is_idempotent(false);
    statement.set_consistency(Consistency::All);
    statement.set_serial_consistency(None);
    let profile = speculative_profile();
    let plan = (0..2).map(|_| SingleConnectionTarget::new(conn.clone()));
    let mut request = Box::pin(run_with_plan(statement, profile, plan));
    assert!(poll!(&mut request).is_pending());
    let first = next_query(&mut queue, Consistency::All, None);
    advance(LIMIT / 2).await;
    assert!(poll!(&mut request).is_pending());
    assert!(queue.try_recv().is_err());
    write_timeout(&conn, first, Consistency::All, "UNLOGGED_BATCH", 2);
    assert!(matches!(
        poll!(&mut request),
        Poll::Ready(Err(RequestError::LastAttemptError(
            RequestAttemptError::DbError(DbError::WriteTimeout { .. }, _)
        )))
    ));
    assert!(queue.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn deadline_blocks_same_and_next_target_retries() {
    crate::test_utils::setup_tracing();
    for next_target in [false, true] {
        for elapsed in [LIMIT, 2 * LIMIT] {
            let (first, mut queue) = fixture();
            let (second, mut retry) = fixture();
            let mut statement = Statement::new(WRITE);
            statement.set_request_timeout(Some(LIMIT));
            statement.set_is_idempotent(true);
            statement.set_consistency(Consistency::All);
            statement.set_serial_consistency(None);
            let profile = ExecutionProfile::builder()
                .request_timeout(Some(3 * LIMIT))
                .build();
            let plan = [first.clone(), second.clone()]
                .into_iter()
                .map(SingleConnectionTarget::new);
            let mut request = Box::pin(run_with_plan(statement, profile, plan));
            assert!(poll!(&mut request).is_pending());
            let stream = next_query(&mut queue, Consistency::All, None);
            advance(elapsed).await;
            if next_target {
                first
                    .router_handle
                    .streams
                    .fail_all(&BrokenConnectionErrorKind::ChannelError.into());
            } else {
                write_timeout(&first, stream, Consistency::All, "BATCH_LOG", 1);
            }
            assert!(matches!(
                poll!(&mut request),
                Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
            ));
            assert!(queue.try_recv().is_err() && retry.try_recv().is_err());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn deadline_blocks_overdue_speculation() {
    crate::test_utils::setup_tracing();
    for elapsed in [LIMIT, 2 * LIMIT] {
        let (conn, mut queue) = fixture();
        let mut request = Box::pin(run(&conn, None, Some(LIMIT), true));
        assert!(poll!(&mut request).is_pending());
        let first = submitted(&mut queue);
        // Both timers are ready on the next poll.
        advance(elapsed).await;
        assert!(matches!(
            poll!(&mut request),
            Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
        ));
        assert!(queue.try_recv().is_err());
        reply(&conn, first);
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_terminal_sibling_response_beats_a_rejected_retry_at_expiry() {
    crate::test_utils::setup_tracing();
    enum Sibling {
        Success,
        TerminalError,
        TransientError,
    }
    for retry_first in [true, false] {
        for sibling in [
            Sibling::Success,
            Sibling::TerminalError,
            Sibling::TransientError,
        ] {
            let (conn, mut queue) = fixture();
            let mut statement = Statement::new(WRITE);
            statement.set_is_idempotent(true);
            statement.set_consistency(Consistency::All);
            statement.set_serial_consistency(None);
            let plan = (0..2).map(|_| SingleConnectionTarget::new(conn.clone()));
            let mut request = Box::pin(run_with_plan(statement, speculative_profile(), plan));
            assert!(poll!(&mut request).is_pending());
            let first = next_query(&mut queue, Consistency::All, None);
            advance(LIMIT / 2).await;
            assert!(poll!(&mut request).is_pending());
            let second = next_query(&mut queue, Consistency::All, None);
            advance(LIMIT / 2).await;
            // Publish both before polling, alternating the wake order.
            let retry = || write_timeout(&conn, first, Consistency::All, "BATCH_LOG", 1);
            let other = || match sibling {
                Sibling::Success => reply(&conn, second),
                Sibling::TerminalError => assert!(conn.router_handle.streams.complete(
                    second,
                    TaskResponse {
                        params: FrameParams::default(),
                        opcode: ResponseOpcode::Error,
                        body: Bytes::from_static(&[0, 0, 0, 10, 0, 0]), // PROTOCOL_ERROR
                    },
                )),
                Sibling::TransientError => {
                    write_timeout(&conn, second, Consistency::All, "COUNTER", 1);
                }
            };
            if retry_first {
                retry();
                other();
            } else {
                other();
                retry();
            }
            let result = poll!(&mut request);
            match sibling {
                Sibling::Success => assert!(matches!(result, Poll::Ready(Ok(())))),
                Sibling::TerminalError => assert!(matches!(
                    result,
                    Poll::Ready(Err(RequestError::LastAttemptError(
                        RequestAttemptError::DbError(DbError::ProtocolError, _)
                    )))
                )),
                Sibling::TransientError => assert!(matches!(
                    result,
                    Poll::Ready(Err(RequestError::RequestTimeout(LIMIT)))
                )),
            }
            assert!(queue.try_recv().is_err());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn launching_a_speculative_fiber_can_use_up_the_remaining_time() {
    use crate::observability::history::{AttemptId, HistoryListener, RequestId, SpeculativeId};
    use crate::policies::retry::RetryDecision;
    use futures::FutureExt as _;

    #[derive(Debug)]
    struct Listener;
    impl HistoryListener for Listener {
        fn log_request_start(&self) -> RequestId {
            RequestId(0)
        }

        fn log_request_success(&self, _: RequestId) {
            panic!("unexpected success");
        }

        fn log_request_error(&self, _: RequestId, error: &RequestError) {
            assert!(matches!(error, RequestError::RequestTimeout(LIMIT)));
        }

        fn log_new_speculative_fiber(&self, _: RequestId) -> SpeculativeId {
            // Tokio advances the paused clock before its first yield.
            let _ = advance(LIMIT / 2).now_or_never();
            SpeculativeId(0)
        }

        fn log_attempt_start(
            &self,
            _: RequestId,
            speculative: Option<SpeculativeId>,
            _: SocketAddr,
        ) -> AttemptId {
            assert!(speculative.is_none(), "admitted after the callback");
            AttemptId(0)
        }

        fn log_attempt_success(&self, _: AttemptId) {}

        fn log_attempt_error(&self, _: AttemptId, _: &RequestAttemptError, _: &RetryDecision) {}
    }

    crate::test_utils::setup_tracing();
    let (conn, mut queue) = fixture();
    let mut statement = Statement::new(WRITE);
    statement.set_is_idempotent(true);
    statement.set_history_listener(Arc::new(Listener));
    let plan = (0..2).map(|_| SingleConnectionTarget::new(conn.clone()));
    let mut request = Box::pin(run_with_plan(statement, speculative_profile(), plan));
    let start = tokio::time::Instant::now();
    assert!(poll!(&mut request).is_pending());
    let first = submitted(&mut queue);
    advance(LIMIT / 2).await;
    // The callback advances the clock during this poll. The timer driver
    // may still need another turn to deliver the wake.
    let outcome = poll!(&mut request);
    assert_eq!(start.elapsed(), LIMIT);
    let result = match outcome {
        Poll::Ready(result) => result,
        Poll::Pending => request.await,
    };
    assert!(matches!(result, Err(RequestError::RequestTimeout(LIMIT))));
    assert!(queue.try_recv().is_err());
    reply(&conn, first);
}
