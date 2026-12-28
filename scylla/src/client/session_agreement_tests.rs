//! A zero interval is allowed. Model an already elapsed timer on every check.

use super::*;
use crate::utils::poll_budget::QUANTUM;
use futures::poll;
use std::cell::Cell;
use std::future::ready;
use std::task::Poll;

#[tokio::test(start_paused = true)]
async fn immediately_ready_checks_leave_room_for_timeout_and_preserve_failure() {
    crate::test_utils::setup_tracing();
    let limit = Duration::from_secs(1);
    let checks = Cell::new(0);
    let mut last = None;
    let mut wait = Box::pin(timeout(
        limit,
        Session::retry_schema_agreement(
            || {
                let n = checks.get() + 1;
                assert!(n <= 2 * QUANTUM, "schema retries did not yield");
                checks.set(n);
                ready(Err(SchemaAgreementError::RequiredHostAbsent(
                    Uuid::from_u128(n.into()),
                )))
            },
            || ready(()),
            &mut last,
        ),
    ));
    assert!(poll!(&mut wait).is_pending());
    assert_eq!(checks.get(), QUANTUM);
    tokio::time::advance(limit).await;
    assert!(matches!(poll!(&mut wait), Poll::Ready(Err(_))));
    drop(wait);
    assert!(
        matches!(last, Some(Err(SchemaAgreementError::RequiredHostAbsent(id)))
        if id == Uuid::from_u128(checks.get().into()))
    );
}

#[tokio::test]
async fn agreement_after_a_ready_burst_resumes_at_the_next_check() {
    crate::test_utils::setup_tracing();
    let checks = Cell::new(0);
    let pauses = Cell::new(0);
    let mut last = None;
    let mut wait = Box::pin(Session::retry_schema_agreement(
        || {
            checks.set(checks.get() + 1);
            ready(Ok((checks.get() > QUANTUM).then_some(Uuid::nil())))
        },
        || {
            pauses.set(pauses.get() + 1);
            ready(())
        },
        &mut last,
    ));
    assert!(poll!(&mut wait).is_pending());
    assert_eq!((checks.get(), pauses.get()), (QUANTUM, QUANTUM));
    assert_eq!(wait.await.unwrap(), Uuid::nil());
    assert_eq!((checks.get(), pauses.get()), (QUANTUM + 1, QUANTUM));
    assert!(matches!(last, Some(Ok(()))));
}

#[test]
fn incompatible_preparations_end_schema_retries() {
    for error in [
        SchemaAgreementError::PrepareError(PrepareError::PreparedMetadataMismatch),
        SchemaAgreementError::RequestError(RequestAttemptError::RepreparedMetadataChanged),
        SchemaAgreementError::PrepareError(PrepareError::AllAttemptsFailed {
            first_attempt: RequestAttemptError::RepreparedMetadataChanged,
        }),
    ] {
        assert!(Session::classify_schema_check_error(&error).is_break());
    }

    let transient = SchemaAgreementError::RequestError(RequestAttemptError::UnableToAllocStreamId);
    assert!(Session::classify_schema_check_error(&transient).is_continue());
}
