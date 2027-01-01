use crate::errors::{DbError, WriteType};

use crate::errors::RequestAttemptError;

use super::{RequestInfo, RetryDecision, RetryPolicy, RetrySession};

/// Default retry policy - retries when there is a high chance that a retry might help.
///
/// Behaviour based on [DataStax Java Driver](https://docs.datastax.com/en/developer/java-driver/4.10/manual/core/retries/)
#[derive(Debug)]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct DefaultRetryPolicy;

impl DefaultRetryPolicy {
    /// Creates a new instance of [DefaultRetryPolicy].
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn new() -> DefaultRetryPolicy {
        DefaultRetryPolicy
    }
}

impl Default for DefaultRetryPolicy {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn default() -> DefaultRetryPolicy {
        DefaultRetryPolicy::new()
    }
}

impl RetryPolicy for DefaultRetryPolicy {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn new_session(&self) -> Box<dyn RetrySession> {
        Box::new(DefaultRetrySession::new())
    }

    #[cpp_contracts_macros::contract(ensures(result.is_some()))]
    fn as_any(&self) -> Option<&dyn std::any::Any> {
        Some(self)
    }
}

/// Implementation of [RetrySession] for [DefaultRetryPolicy].
pub struct DefaultRetrySession {
    was_unavailable_retry: bool,
    was_read_timeout_retry: bool,
    was_write_timeout_retry: bool,
}

impl DefaultRetrySession {
    /// Creates a new instance of [DefaultRetrySession].
    // TODO(2.0): unpub this.
    #[cpp_contracts_macros::contract(
        ensures(!result.was_unavailable_retry && !result.was_read_timeout_retry && !result.was_write_timeout_retry)
    )]
    pub fn new() -> DefaultRetrySession {
        DefaultRetrySession {
            was_unavailable_retry: false,
            was_read_timeout_retry: false,
            was_write_timeout_retry: false,
        }
    }
}

// TODO(2.0): remove this.
impl Default for DefaultRetrySession {
    #[cpp_contracts_macros::contract(
        ensures(!result.was_unavailable_retry && !result.was_read_timeout_retry && !result.was_write_timeout_retry)
    )]
    fn default() -> DefaultRetrySession {
        DefaultRetrySession {
            was_unavailable_retry: false,
            was_read_timeout_retry: false,
            was_write_timeout_retry: false,
        }
    }
}

// Classify the error first. The session then applies the serial guard
// and consumes at most one independent allowance.
#[repr(u8)]
enum RetryCandidate {
    Never = 0,
    Next = 1,
    Unavailable = 2,
    ReadTimeout = 3,
    WriteTimeout = 4,
}

#[repr(u8)]
enum RetryTarget {
    None = 0,
    Same = 1,
    Next = 2,
}

impl DefaultRetrySession {
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(result == if serial { 0 } else {
            if candidate.tag == 1 || (candidate.tag == 2 && !old(self.was_unavailable_retry)) { 2 }
            else { if (candidate.tag == 3 && !old(self.was_read_timeout_retry)) ||
                      (candidate.tag == 4 && !old(self.was_write_timeout_retry)) { 1 } else { 0 } }
        } &&
        self.was_unavailable_retry == (old(self.was_unavailable_retry) || (!serial && candidate.tag == 2)) &&
        self.was_read_timeout_retry == (old(self.was_read_timeout_retry) || (!serial && candidate.tag == 3)) &&
        self.was_write_timeout_retry == (old(self.was_write_timeout_retry) || (!serial && candidate.tag == 4)))
    )]
    fn take_retry(&mut self, serial: bool, candidate: RetryCandidate) -> RetryTarget {
        if serial {
            return RetryTarget::None;
        }
        match candidate {
            RetryCandidate::Never => RetryTarget::None,
            RetryCandidate::Next => RetryTarget::Next,
            RetryCandidate::Unavailable if !self.was_unavailable_retry => {
                self.was_unavailable_retry = true;
                RetryTarget::Next
            }
            RetryCandidate::ReadTimeout if !self.was_read_timeout_retry => {
                self.was_read_timeout_retry = true;
                RetryTarget::Same
            }
            RetryCandidate::WriteTimeout if !self.was_write_timeout_retry => {
                self.was_write_timeout_retry = true;
                RetryTarget::Same
            }
            _ => RetryTarget::None,
        }
    }

    #[cfg(scylla_contract_mutations)]
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(result == if serial { 0 } else {
            if candidate.tag == 1 || (candidate.tag == 2 && !old(self.was_unavailable_retry)) { 2 }
            else { if (candidate.tag == 3 && !old(self.was_read_timeout_retry)) ||
                      (candidate.tag == 4 && !old(self.was_write_timeout_retry)) { 1 } else { 0 } }
        } &&
        self.was_unavailable_retry == (old(self.was_unavailable_retry) || (!serial && candidate.tag == 2)) &&
        self.was_read_timeout_retry == (old(self.was_read_timeout_retry) || (!serial && candidate.tag == 3)) &&
        self.was_write_timeout_retry == (old(self.was_write_timeout_retry) || (!serial && candidate.tag == 4)))
    )]
    fn second_retry(&mut self, serial: bool, candidate: RetryCandidate) -> RetryTarget {
        if serial {
            return RetryTarget::None;
        }
        match candidate {
            RetryCandidate::Never => RetryTarget::None,
            RetryCandidate::Next => RetryTarget::Next,
            RetryCandidate::Unavailable => {
                self.was_unavailable_retry = true;
                RetryTarget::Next
            }
            RetryCandidate::ReadTimeout if !self.was_read_timeout_retry => {
                self.was_read_timeout_retry = true;
                RetryTarget::Same
            }
            RetryCandidate::WriteTimeout if !self.was_write_timeout_retry => {
                self.was_write_timeout_retry = true;
                RetryTarget::Same
            }
            _ => RetryTarget::None,
        }
    }

    #[cfg(scylla_contract_mutations)]
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(result == if serial { 0 } else {
            if candidate.tag == 1 || (candidate.tag == 2 && !old(self.was_unavailable_retry)) { 2 }
            else { if (candidate.tag == 3 && !old(self.was_read_timeout_retry)) ||
                      (candidate.tag == 4 && !old(self.was_write_timeout_retry)) { 1 } else { 0 } }
        } &&
        self.was_unavailable_retry == (old(self.was_unavailable_retry) || (!serial && candidate.tag == 2)) &&
        self.was_read_timeout_retry == (old(self.was_read_timeout_retry) || (!serial && candidate.tag == 3)) &&
        self.was_write_timeout_retry == (old(self.was_write_timeout_retry) || (!serial && candidate.tag == 4)))
    )]
    fn wrong_flag(&mut self, serial: bool, candidate: RetryCandidate) -> RetryTarget {
        if serial {
            return RetryTarget::None;
        }
        match candidate {
            RetryCandidate::Never => RetryTarget::None,
            RetryCandidate::Next => RetryTarget::Next,
            RetryCandidate::Unavailable if !self.was_unavailable_retry => {
                self.was_unavailable_retry = true;
                RetryTarget::Next
            }
            RetryCandidate::ReadTimeout if !self.was_read_timeout_retry => {
                self.was_write_timeout_retry = true;
                RetryTarget::Same
            }
            RetryCandidate::WriteTimeout if !self.was_write_timeout_retry => {
                self.was_write_timeout_retry = true;
                RetryTarget::Same
            }
            _ => RetryTarget::None,
        }
    }

    #[cfg(scylla_contract_mutations)]
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(result == if serial { 0 } else {
            if candidate.tag == 1 || (candidate.tag == 2 && !old(self.was_unavailable_retry)) { 2 }
            else { if (candidate.tag == 3 && !old(self.was_read_timeout_retry)) ||
                      (candidate.tag == 4 && !old(self.was_write_timeout_retry)) { 1 } else { 0 } }
        } &&
        self.was_unavailable_retry == (old(self.was_unavailable_retry) || (!serial && candidate.tag == 2)) &&
        self.was_read_timeout_retry == (old(self.was_read_timeout_retry) || (!serial && candidate.tag == 3)) &&
        self.was_write_timeout_retry == (old(self.was_write_timeout_retry) || (!serial && candidate.tag == 4)))
    )]
    fn missing_serial_guard(&mut self, serial: bool, candidate: RetryCandidate) -> RetryTarget {
        let _ = serial;
        match candidate {
            RetryCandidate::Never => RetryTarget::None,
            RetryCandidate::Next => RetryTarget::Next,
            RetryCandidate::Unavailable if !self.was_unavailable_retry => {
                self.was_unavailable_retry = true;
                RetryTarget::Next
            }
            RetryCandidate::ReadTimeout if !self.was_read_timeout_retry => {
                self.was_read_timeout_retry = true;
                RetryTarget::Same
            }
            RetryCandidate::WriteTimeout if !self.was_write_timeout_retry => {
                self.was_write_timeout_retry = true;
                RetryTarget::Same
            }
            _ => RetryTarget::None,
        }
    }
}

#[cpp_contracts_macros::contract(ensures(result == (received >= required && !data_present)))]
fn retry_read(received: i32, required: i32, data_present: bool) -> bool {
    received >= required && !data_present
}

#[cpp_contracts_macros::contract(ensures(result == (idempotent && batch_log)))]
fn retry_write(idempotent: bool, batch_log: bool) -> bool {
    idempotent && batch_log
}

impl RetrySession for DefaultRetrySession {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn decide_should_retry(&mut self, request_info: RequestInfo) -> RetryDecision {
        // Do not remove this lint!
        // It's there for a reason - we don't want new variants
        // automatically fall under `_` pattern when they are introduced.
        #[deny(clippy::wildcard_enum_match_arm)]
        let candidate = match request_info.error {
            // With connection broken, we don't know if request was executed.
            RequestAttemptError::BrokenConnectionError(_) => {
                if request_info.is_idempotent {
                    RetryCandidate::Next
                } else {
                    RetryCandidate::Never
                }
            }
            // DbErrors
            RequestAttemptError::DbError(db_error, _) => {
                // Do not remove this lint!
                // It's there for a reason - we don't want new variants
                // automatically fall under `_` pattern when they are introduced.
                #[deny(clippy::wildcard_enum_match_arm)]
                match db_error {
                    // Basic errors - there are some problems on this node
                    // Retry on a different one if possible
                    DbError::Overloaded | DbError::ServerError | DbError::TruncateError => {
                        if request_info.is_idempotent {
                            RetryCandidate::Next
                        } else {
                            RetryCandidate::Never
                        }
                    }
                    // Unavailable - the current node believes that not enough nodes
                    // are alive to satisfy specified consistency requirements.
                    // Maybe this node has network problems - try a different one.
                    // Perform at most one retry - it's unlikely that two nodes
                    // have network problems at the same time
                    DbError::Unavailable { .. } => RetryCandidate::Unavailable,
                    // ReadTimeout - coordinator didn't receive enough replies in time.
                    // Retry at most once and only if there were actually enough replies
                    // to satisfy consistency but they were all just checksums (data_present == false).
                    // This happens when the coordinator picked replicas that were overloaded/dying.
                    // Retried request should have some useful response because the node will detect
                    // that these replicas are dead.
                    DbError::ReadTimeout {
                        received,
                        required,
                        data_present,
                        ..
                    } => {
                        if retry_read(*received, *required, *data_present) {
                            RetryCandidate::ReadTimeout
                        } else {
                            RetryCandidate::Never
                        }
                    }
                    // Write timeout - coordinator didn't receive enough replies in time.
                    // Retry at most once and only for BatchLog write.
                    // Coordinator probably didn't detect the nodes as dead.
                    // By the time we retry they should be detected as dead.
                    DbError::WriteTimeout { write_type, .. } => {
                        if retry_write(
                            request_info.is_idempotent,
                            matches!(write_type, WriteType::BatchLog),
                        ) {
                            RetryCandidate::WriteTimeout
                        } else {
                            RetryCandidate::Never
                        }
                    }
                    // The node is still bootstrapping it can't execute the request, we should try another one
                    DbError::IsBootstrapping => RetryCandidate::Next,
                    // In all other cases propagate the error to the user
                    DbError::SyntaxError
                    | DbError::Invalid
                    | DbError::AlreadyExists { .. }
                    | DbError::FunctionFailure { .. }
                    | DbError::AuthenticationError
                    | DbError::Unauthorized
                    | DbError::ConfigError
                    | DbError::ReadFailure { .. }
                    | DbError::WriteFailure { .. }
                    | DbError::Unprepared { .. }
                    | DbError::ProtocolError
                    | DbError::RateLimitReached { .. }
                    | DbError::Other(_)
                    | _ => RetryCandidate::Never,
                }
            }
            // Connection to the contacted node is overloaded, try another one
            RequestAttemptError::UnableToAllocStreamId => RetryCandidate::Next,
            // In all other cases propagate the error to the user
            RequestAttemptError::BodyExtensionsParseError(_)
            | RequestAttemptError::CqlErrorParseError(_)
            | RequestAttemptError::CqlRequestSerialization(_)
            | RequestAttemptError::CqlResultParseError(_)
            | RequestAttemptError::NonfinishedPagingState
            | RequestAttemptError::RepreparedIdChanged { .. }
            | RequestAttemptError::RepreparedMetadataChanged
            | RequestAttemptError::RepreparedIdMissingInBatch
            | RequestAttemptError::Timestamp(_)
            | RequestAttemptError::SerializationError(_)
            | RequestAttemptError::UnexpectedResponse(_) => RetryCandidate::Never,
        };
        match self.take_retry(request_info.consistency.is_serial(), candidate) {
            RetryTarget::None => RetryDecision::DontRetry,
            RetryTarget::Same => RetryDecision::RetrySameTarget(None),
            RetryTarget::Next => RetryDecision::RetryNextTarget(None),
        }
    }

    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(!self.was_unavailable_retry && !self.was_read_timeout_retry && !self.was_write_timeout_retry)
    )]
    fn reset(&mut self) {
        self.was_unavailable_retry = false;
        self.was_read_timeout_retry = false;
        self.was_write_timeout_retry = false;
    }
}

#[cfg(scylla_contract_mutations)]
impl DefaultRetrySession {
    #[allow(dead_code)]
    #[cpp_contracts_macros::contract(
        modifies(self),
        ensures(!self.was_unavailable_retry && !self.was_read_timeout_retry && !self.was_write_timeout_retry)
    )]
    fn partial_reset(&mut self) {
        self.was_unavailable_retry = false;
        self.was_read_timeout_retry = false;
    }
}

#[cfg(test)]
mod tests {
    use super::{DefaultRetryPolicy, RequestInfo, RetryDecision, RetryPolicy};
    use crate::errors::{BrokenConnectionErrorKind, RequestAttemptError};
    use crate::errors::{DbError, WriteType};
    use crate::frame::frame_errors::{BatchSerializationError, CqlRequestSerializationError};
    use crate::statement::Consistency;
    use crate::test_utils::setup_tracing;
    use bytes::Bytes;

    fn make_request_info(error: &RequestAttemptError, is_idempotent: bool) -> RequestInfo<'_> {
        RequestInfo {
            error,
            is_idempotent,
            consistency: Consistency::One,
        }
    }

    // Asserts that default policy never retries for this Error
    fn default_policy_assert_never_retries(error: RequestAttemptError) {
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, false)),
            RetryDecision::DontRetry
        );

        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, true)),
            RetryDecision::DontRetry
        );
    }

    #[test]
    fn default_never_retries() {
        setup_tracing();
        let never_retried_dberrors = vec![
            DbError::SyntaxError,
            DbError::Invalid,
            DbError::AlreadyExists {
                keyspace: String::new(),
                table: String::new(),
            },
            DbError::FunctionFailure {
                keyspace: String::new(),
                function: String::new(),
                arg_types: vec![],
            },
            DbError::AuthenticationError,
            DbError::Unauthorized,
            DbError::ConfigError,
            DbError::ReadFailure {
                consistency: Consistency::Two,
                received: 2,
                required: 1,
                numfailures: 1,
                data_present: false,
            },
            DbError::WriteFailure {
                consistency: Consistency::Two,
                received: 1,
                required: 2,
                numfailures: 1,
                write_type: WriteType::BatchLog,
            },
            DbError::Unprepared {
                statement_id: Bytes::from_static(b"deadbeef"),
            },
            DbError::ProtocolError,
            DbError::Other(0x124816),
        ];

        for dberror in never_retried_dberrors {
            default_policy_assert_never_retries(RequestAttemptError::DbError(
                dberror,
                String::new(),
            ));
        }

        default_policy_assert_never_retries(RequestAttemptError::RepreparedIdMissingInBatch);
        default_policy_assert_never_retries(RequestAttemptError::RepreparedMetadataChanged);
        default_policy_assert_never_retries(RequestAttemptError::RepreparedIdChanged {
            statement: String::new(),
            expected_id: vec![],
            reprepared_id: vec![],
        });
        default_policy_assert_never_retries(RequestAttemptError::CqlRequestSerialization(
            CqlRequestSerializationError::BatchSerialization(
                BatchSerializationError::TooManyStatements(u16::MAX as usize + 1),
            ),
        ));
    }

    // Asserts that for this error policy retries on next on idempotent queries only
    fn default_policy_assert_idempotent_next(error: RequestAttemptError) {
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, false)),
            RetryDecision::DontRetry
        );

        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, true)),
            RetryDecision::RetryNextTarget(None)
        );
    }

    #[test]
    fn default_idempotent_next_retries() {
        setup_tracing();
        let idempotent_next_errors = vec![
            RequestAttemptError::DbError(DbError::Overloaded, String::new()),
            RequestAttemptError::DbError(DbError::TruncateError, String::new()),
            RequestAttemptError::DbError(DbError::ServerError, String::new()),
            RequestAttemptError::BrokenConnectionError(
                BrokenConnectionErrorKind::TooManyOrphanedStreamIds(5).into(),
            ),
        ];

        for error in idempotent_next_errors {
            default_policy_assert_idempotent_next(error);
        }
    }

    // Always retry on next node if current one is bootstrapping
    #[test]
    fn default_bootstrapping() {
        setup_tracing();
        let error = RequestAttemptError::DbError(DbError::IsBootstrapping, String::new());

        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, false)),
            RetryDecision::RetryNextTarget(None)
        );

        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&error, true)),
            RetryDecision::RetryNextTarget(None)
        );
    }

    #[test]
    fn limited_retry_decisions_preserve_independent_session_state() {
        use super::{DefaultRetrySession, RetrySession};

        fn flags(s: &DefaultRetrySession) -> [bool; 3] {
            [
                s.was_unavailable_retry,
                s.was_read_timeout_retry,
                s.was_write_timeout_retry,
            ]
        }

        let unavailable = DbError::Unavailable {
            consistency: Consistency::Two,
            required: 2,
            alive: 1,
        };
        let read = |received, data_present| DbError::ReadTimeout {
            consistency: Consistency::Two,
            received,
            required: 2,
            data_present,
        };
        let write = |write_type| DbError::WriteTimeout {
            consistency: Consistency::Two,
            received: 1,
            required: 2,
            write_type,
        };
        // Reference eligibility from the original three match arms.
        let cases = [
            (unavailable, 0, true),
            (read(1, false), 1, false),
            (read(2, true), 1, false),
            (read(2, false), 1, true),
            (read(3, false), 1, true),
            // Exercise the protocol mapping and the actual retry decision.
            // BATCH means the batch log was written successfully. Only
            // BATCH_LOG can consume the write retry allowance.
            (write(WriteType::from("SIMPLE")), 2, false),
            (write(WriteType::from("BATCH")), 2, false),
            (write(WriteType::from("UNLOGGED_BATCH")), 2, false),
            (write(WriteType::from("COUNTER")), 2, false),
            (write(WriteType::from("CAS")), 2, false),
            (write(WriteType::from("VIEW")), 2, false),
            (write(WriteType::from("CDC")), 2, false),
            (write(WriteType::from("UNKNOWN")), 2, false),
            (write(WriteType::from("BATCH_LOG")), 2, true),
        ];
        let other = DefaultRetrySession::new();
        for mask in 0..8 {
            for consistency in [
                Consistency::Serial,
                Consistency::LocalSerial,
                Consistency::One,
            ] {
                for idempotent in [false, true] {
                    let mut session = DefaultRetrySession {
                        was_unavailable_retry: mask & 1 != 0,
                        was_read_timeout_retry: mask & 2 != 0,
                        was_write_timeout_retry: mask & 4 != 0,
                    };
                    let mut expected = flags(&session);
                    for round in 0..3 {
                        if round == 2 {
                            session.reset();
                            expected = [false; 3];
                            assert_eq!(flags(&session), expected);
                        }
                        for (error, index, eligible) in &cases {
                            let error = RequestAttemptError::DbError(error.clone(), String::new());
                            let allowed = consistency == Consistency::One
                                && !expected[*index]
                                && *eligible
                                && (*index != 2 || idempotent);
                            let decision = if allowed {
                                expected[*index] = true;
                                if *index == 0 {
                                    RetryDecision::RetryNextTarget(None)
                                } else {
                                    RetryDecision::RetrySameTarget(None)
                                }
                            } else {
                                RetryDecision::DontRetry
                            };
                            assert_eq!(
                                session.decide_should_retry(RequestInfo {
                                    error: &error,
                                    is_idempotent: idempotent,
                                    consistency,
                                }),
                                decision
                            );
                            assert_eq!(flags(&session), expected);
                            assert_eq!(flags(&other), [false; 3]);
                        }
                    }
                }
            }
        }
    }

    // On Unavailable error we retry one time no matter the idempotence
    #[test]
    fn default_unavailable() {
        setup_tracing();
        let error = RequestAttemptError::DbError(
            DbError::Unavailable {
                consistency: Consistency::Two,
                required: 2,
                alive: 1,
            },
            String::new(),
        );

        let mut policy_not_idempotent = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy_not_idempotent.decide_should_retry(make_request_info(&error, false)),
            RetryDecision::RetryNextTarget(None)
        );
        assert_eq!(
            policy_not_idempotent.decide_should_retry(make_request_info(&error, false)),
            RetryDecision::DontRetry
        );

        let mut policy_idempotent = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy_idempotent.decide_should_retry(make_request_info(&error, true)),
            RetryDecision::RetryNextTarget(None)
        );
        assert_eq!(
            policy_idempotent.decide_should_retry(make_request_info(&error, true)),
            RetryDecision::DontRetry
        );
    }

    // On ReadTimeout we retry one time if there were enough responses and the data was present no matter the idempotence
    #[test]
    fn default_read_timeout() {
        setup_tracing();
        // Enough responses and data_present == false - coordinator received only checksums
        let enough_responses_no_data = RequestAttemptError::DbError(
            DbError::ReadTimeout {
                consistency: Consistency::Two,
                received: 2,
                required: 2,
                data_present: false,
            },
            String::new(),
        );

        // Not idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_no_data, false)),
            RetryDecision::RetrySameTarget(None)
        );
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_no_data, false)),
            RetryDecision::DontRetry
        );

        // Idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_no_data, true)),
            RetryDecision::RetrySameTarget(None)
        );
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_no_data, true)),
            RetryDecision::DontRetry
        );

        // Enough responses but data_present == true - coordinator probably timed out
        // waiting for read-repair acknowledgement.
        let enough_responses_with_data = RequestAttemptError::DbError(
            DbError::ReadTimeout {
                consistency: Consistency::Two,
                received: 2,
                required: 2,
                data_present: true,
            },
            String::new(),
        );

        // Not idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_with_data, false)),
            RetryDecision::DontRetry
        );

        // Idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&enough_responses_with_data, true)),
            RetryDecision::DontRetry
        );

        // Not enough responses, data_present == true
        let not_enough_responses_with_data = RequestAttemptError::DbError(
            DbError::ReadTimeout {
                consistency: Consistency::Two,
                received: 1,
                required: 2,
                data_present: true,
            },
            String::new(),
        );

        // Not idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&not_enough_responses_with_data, false)),
            RetryDecision::DontRetry
        );

        // Idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&not_enough_responses_with_data, true)),
            RetryDecision::DontRetry
        );
    }

    // WriteTimeout will retry once when the request is idempotent and write_type == BatchLog
    #[test]
    fn default_write_timeout() {
        setup_tracing();
        // WriteType == BatchLog
        let good_write_type = RequestAttemptError::DbError(
            DbError::WriteTimeout {
                consistency: Consistency::Two,
                received: 1,
                required: 2,
                write_type: WriteType::BatchLog,
            },
            String::new(),
        );

        // Not idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&good_write_type, false)),
            RetryDecision::DontRetry
        );

        // Idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&good_write_type, true)),
            RetryDecision::RetrySameTarget(None)
        );
        assert_eq!(
            policy.decide_should_retry(make_request_info(&good_write_type, true)),
            RetryDecision::DontRetry
        );

        // WriteType != BatchLog
        let bad_write_type = RequestAttemptError::DbError(
            DbError::WriteTimeout {
                consistency: Consistency::Two,
                received: 4,
                required: 2,
                write_type: WriteType::Simple,
            },
            String::new(),
        );

        // Not idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&bad_write_type, false)),
            RetryDecision::DontRetry
        );

        // Idempotent
        let mut policy = DefaultRetryPolicy::new().new_session();
        assert_eq!(
            policy.decide_should_retry(make_request_info(&bad_write_type, true)),
            RetryDecision::DontRetry
        );
    }
}
