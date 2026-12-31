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

fn write_timeout(conn: &Connection, id: i16, kind: &str, received: i32) {
    // ERROR 0x1100, empty message, CL ALL, <received> of three replies.
    let mut body = vec![0, 0, 0x11, 0, 0, 0, 0, 5];
    body.extend(received.to_be_bytes());
    body.extend(3_i32.to_be_bytes());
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
            write_timeout(&conn, stream, kind, received);
            if let Some(level) = retry.filter(|_| idempotent) {
                assert!(poll!(&mut request).is_pending());
                let stream = next_query(&mut queue, level, None);
                // The first decision spent the allowance. The same policy
                // must now propagate even a normally ignorable write timeout.
                write_timeout(&conn, stream, "SIMPLE", 1);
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
