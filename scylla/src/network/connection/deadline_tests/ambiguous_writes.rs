//! Two histories differ only in whether the peer applied the first write.
//! See contracts/limits/ambiguous-writes.md for the observation boundary.

use super::*;
use crate::errors::ExecutionError;
use crate::frame::frame_errors::FrameHeaderParseError;
use crate::frame::types::read_long_string;
use std::io::ErrorKind;
use std::task::Poll;

const INCREMENT: &str = "UPDATE counters SET n = n + 1 WHERE k = 1";
const ASSIGN: &str = "UPDATE values_by_key SET n = 7 WHERE k = 1";

#[derive(Default)]
struct Peer {
    value: u32,
    applications: u32,
}

impl Peer {
    fn apply(&mut self, frame: &SerializedRequest) {
        // Uncompressed QUERY with a nine-byte protocol v4 header.
        let query = read_long_string(&mut &frame.get_data()[9..]).unwrap();
        self.applications += 1;
        match query {
            INCREMENT => self.value += 1,
            ASSIGN => self.value = 7,
            _ => unreachable!(),
        }
    }
}

#[derive(Debug, PartialEq)]
enum Observation {
    Disconnected,
    RetriedSuccessfully,
    TimedOut,
}

enum Failure {
    Disconnect,
    Timeout,
}

async fn run_pair(query: &str, idempotent: bool, failure: Failure) -> (Observation, [Peer; 2]) {
    let run = async |apply_first: bool| {
        let mut peer = Peer::default();
        let (first, mut first_queue) = fixture();
        let (second, mut second_queue) = fixture();
        let plan = [first.clone(), second.clone()]
            .into_iter()
            .map(SingleConnectionTarget::new);
        let mut statement = Statement::new(query);
        statement.set_is_idempotent(idempotent);
        statement.set_request_timeout(Some(LIMIT));
        let profile = ExecutionProfile::builder().build();
        let mut request = Box::pin(run_with_plan(statement, profile, plan));
        assert!(poll!(&mut request).is_pending());
        let frame = first_queue.try_recv().unwrap();
        if apply_first {
            peer.apply(&frame);
        }

        match failure {
            Failure::Timeout => advance(LIMIT).await,
            Failure::Disconnect => {
                let eof = FrameHeaderParseError::HeaderIoError(ErrorKind::UnexpectedEof.into());
                let broken = BrokenConnectionErrorKind::FrameHeaderParseError(eof);
                first.router_handle.streams.fail_all(&broken.into());
            }
        }

        let observation = match poll!(&mut request) {
            Poll::Pending => {
                // The runner chose the next target. Let this attempt succeed.
                let retry = second_queue.try_recv().unwrap();
                assert_eq!(&retry.get_data()[9..], &frame.get_data()[9..]);
                peer.apply(&retry);
                let id = i16::from_be_bytes(retry.get_data()[2..4].try_into().unwrap());
                reply(&second, id);
                assert!(matches!(poll!(&mut request), Poll::Ready(Ok(()))));
                Observation::RetriedSuccessfully
            }
            Poll::Ready(Err(error)) => match error.into_execution_error() {
                ExecutionError::RequestTimeout(LIMIT) => Observation::TimedOut,
                ExecutionError::LastAttemptError(RequestAttemptError::BrokenConnectionError(e)) => {
                    assert!(matches!(
                        e.downcast_ref::<BrokenConnectionErrorKind>(),
                        Some(BrokenConnectionErrorKind::FrameHeaderParseError(
                            FrameHeaderParseError::HeaderIoError(io)
                        )) if io.kind() == ErrorKind::UnexpectedEof
                    ));
                    Observation::Disconnected
                }
                other => panic!("unexpected error: {other}"),
            },
            Poll::Ready(Ok(())) => panic!("success without a reply"),
        };
        assert!(first_queue.try_recv().is_err());
        assert!(second_queue.try_recv().is_err());
        (frame, observation, peer)
    };

    let (first, outcome, missed) = run(false).await;
    let (second, other_outcome, applied) = run(true).await;
    assert_eq!(first.get_data(), second.get_data());
    assert_eq!(outcome, other_outcome);
    (outcome, [missed, applied])
}

#[tokio::test(start_paused = true)]
async fn counter_cannot_be_guaranteed_exactly_once() {
    crate::test_utils::setup_tracing();
    let (observation, peers) = run_pair(INCREMENT, false, Failure::Disconnect).await;
    assert_eq!(observation, Observation::Disconnected);
    assert_eq!(peers.map(|p| p.value), [0, 1]);

    // Negative control: a false declaration authorizes an unsafe replay.
    let (observation, peers) = run_pair(INCREMENT, true, Failure::Disconnect).await;
    assert_eq!(observation, Observation::RetriedSuccessfully);
    assert_eq!(peers.map(|p| p.value), [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn idempotent_replay_preserves_value_but_can_execute_twice() {
    crate::test_utils::setup_tracing();
    let (observation, [missed, applied]) = run_pair(ASSIGN, true, Failure::Disconnect).await;
    assert_eq!(observation, Observation::RetriedSuccessfully);
    assert_eq!([missed.value, applied.value], [7, 7]);
    assert_eq!([missed.applications, applied.applications], [1, 2]);
}

#[tokio::test(start_paused = true)]
async fn timeout_does_not_imply_rollback() {
    crate::test_utils::setup_tracing();
    for (query, idempotent, value) in [(INCREMENT, false, 1), (ASSIGN, true, 7)] {
        let (observation, peers) = run_pair(query, idempotent, Failure::Timeout).await;
        assert_eq!(observation, Observation::TimedOut);
        assert_eq!(peers.map(|p| p.value), [0, value]);
    }
}
