use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use rand::{Rng, seq::IndexedRandom};
use tokio::sync::mpsc;

#[cfg(test)]
use crate::setup_tracing;

use crate::{
    TargetShard,
    frame::{FrameOpcode, FrameParams, RequestFrame, RequestOpcode, ResponseFrame, ResponseOpcode},
};
use scylla_cql::frame::protocol_features::ProtocolFeatures;
use scylla_cql::frame::response::error::DbError;
use scylla_cql::frame::types::Consistency;

/// Specifies when an associated [Reaction] will be performed.
/// Conditions are subject to logic, with `not()`, `and()` and `or()`
/// convenience functions.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Debug, Clone)]
pub enum Condition {
    True,

    False,

    Not(Box<Condition>),

    And(Box<Condition>, Box<Condition>),

    Or(Box<Condition>, Box<Condition>),

    /// True iff the frame has come in the n-th driver connection established with the driver.
    ConnectionSeqNo(usize),

    /// True iff the frame has the given opcode (and is a request).
    RequestOpcode(RequestOpcode),

    /// True iff the frame has the given opcode (and is a response).
    ResponseOpcode(ResponseOpcode),

    /// An empty pattern matches any body.
    /// True iff the frame body contains the given byte slice, with case-sensitive comparison.
    BodyContainsCaseSensitive(Box<[u8]>),

    /// An empty pattern matches any body.
    /// True iff the frame body contains the given byte slice, with case-insensitive comparison (ASCII only).
    BodyContainsCaseInsensitive(Box<[u8]>),

    /// True with the given probability. Values outside [0, 1] and NaN never match.
    RandomWithProbability(f64),

    /// True for predefined number of evaluations, then always false.
    TrueForLimitedTimes(usize),

    /// True iff the request is an EXECUTE of a statement that was prepared through the proxy
    /// (on any connection) with a query containing the given text (case-sensitive).
    ///
    /// Statements prepared before the proxy started are not matched.
    ExecutedQueryContains(Box<str>),

    /// True if any REGISTER was sent on this connection. Useful to filter out control connection messages.
    ConnectionRegisteredAnyEvent,

    /// True iff the request frame has the given consistency level.
    /// Only applicable to request frames (Query, Execute, Batch).
    /// Returns false for response frames or requests that cannot be deserialized.
    /// The provided [ProtocolFeatures] must match the features negotiated between
    /// the driver and the server for correct deserialization of the frame.
    RequestConsistency(Consistency, ProtocolFeatures),
}

/// The context in which [`Conditions`](Condition) are evaluated.
pub(crate) struct EvaluationContext {
    pub(crate) connection_seq_no: usize,
    pub(crate) connection_has_events: bool,
    pub(crate) opcode: FrameOpcode,
    pub(crate) frame_body: Bytes,
    /// For an EXECUTE request, the query text of the statement it executes, if known.
    pub(crate) executed_query: Option<Arc<str>>,
}

impl Condition {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn eval(&mut self, ctx: &EvaluationContext) -> bool {
        match self {
            Condition::True => true,

            Condition::False => false,

            Condition::Not(c) => !c.eval(ctx),

            Condition::And(c1, c2) => c1.eval(ctx) && c2.eval(ctx),

            Condition::Or(c1, c2) => c1.eval(ctx) || c2.eval(ctx),

            Condition::ConnectionSeqNo(no) => *no == ctx.connection_seq_no,

            Condition::RequestOpcode(expected) => ctx.opcode == FrameOpcode::Request(*expected),
            Condition::ResponseOpcode(expected) => ctx.opcode == FrameOpcode::Response(*expected),

            Condition::BodyContainsCaseSensitive(pattern) => {
                let Some(width) = std::num::NonZeroUsize::new(pattern.len()) else {
                    return true;
                };
                ctx.frame_body
                    .windows(width.get())
                    .any(|window| window == pattern.as_ref())
            }
            Condition::BodyContainsCaseInsensitive(pattern) => {
                let Some(width) = std::num::NonZeroUsize::new(pattern.len()) else {
                    return true;
                };
                std::str::from_utf8(pattern).is_ok()
                    && ctx.frame_body.windows(width.get()).any(|window| {
                        window
                            .iter()
                            .zip(pattern.iter())
                            .all(|(a, b)| a.eq_ignore_ascii_case(b))
                    })
            }
            Condition::RandomWithProbability(probability) => {
                (0.0..=1.0).contains(probability) && rand::rng().random_bool(*probability)
            }

            Condition::TrueForLimitedTimes(times) => {
                let val = *times > 0;
                if val {
                    *times = times.saturating_sub(1);
                }
                val
            }

            Condition::ExecutedQueryContains(text) => ctx
                .executed_query
                .as_deref()
                .is_some_and(|query| query.contains(&**text)),

            Condition::ConnectionRegisteredAnyEvent => ctx.connection_has_events,

            Condition::RequestConsistency(expected_cl, features) => match ctx.opcode {
                FrameOpcode::Request(opcode) => {
                    let frame = RequestFrame::new(
                        FrameParams {
                            version: 0x04,
                            flags: 0,
                            stream: 0,
                        },
                        opcode,
                        ctx.frame_body.clone(),
                    );
                    frame
                        .deserialize(features)
                        .ok()
                        .and_then(|req| req.get_consistency())
                        == Some(*expected_cl)
                }
                FrameOpcode::Response(_) => false,
            },
        }
    }

    /// A convenience function for creating [Condition::Not] variant.
    #[expect(clippy::should_implement_trait)]
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn not(c: Self) -> Self {
        Condition::Not(Box::new(c))
    }

    /// A convenience function for creating [Condition::And] variant.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn and(self, c2: Self) -> Self {
        Self::And(Box::new(self), Box::new(c2))
    }

    /// A convenience function for creating [Condition::Or] variant.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn or(self, c2: Self) -> Self {
        Self::Or(Box::new(self), Box::new(c2))
    }

    /// A convenience function for creating a tree with [Condition::And] variant in nodes.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub fn all(cs: impl IntoIterator<Item = Self>) -> Self {
        let mut cs = cs.into_iter();
        match cs.next() {
            None => Self::True, // The trivial case for the \forall quantifier.
            Some(mut c) => {
                for head in cs {
                    c = head.and(c);
                }
                c
            }
        }
    }

    /// A convenience function for creating a tree with [Condition::Or] variant in nodes.
    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    pub fn any(cs: impl IntoIterator<Item = Self>) -> Self {
        let mut cs = cs.into_iter();
        match cs.next() {
            None => Self::False, // The trivial case for the \exists quantifier.
            Some(mut c) => {
                for head in cs {
                    c = head.or(c);
                }
                c
            }
        }
    }
}

/// Just a trait to unify API of both [RequestReaction] and [ResponseReaction].
/// As they are both analogous, I will describe them here.
/// - `to_addressee` and `to_sender` field correspond to actions that the proxy should perform
///   towards the frame's intended receiver and sender, respectively.
/// - `drop_connection`'s outer `Option` denotes whether proxy should drop connection after
///   performing the remaining actions, and its inner `Option` contains the delay of the drop.
/// - `feedback_channel` is a channel to which proxy shall send any frame that matches the rule.
///   It can be useful for testing that a particular node was the intended adressee of the frame.
///
/// `Reaction` contains useful constructors of common-case Reactions. The names should be
/// self-explanatory.
pub trait Reaction: Sized {
    type Incoming;
    type Returning;

    /// Does nothing extraordinary, i.e. passes the frame with no changes to it.
    fn noop() -> Self;

    /// Drops frame, i.e. passes it into void.
    fn drop_frame() -> Self;

    /// Passes the frame only after specified delay.
    fn delay(time: Duration) -> Self;

    /// Instead of passing the frame to the addressee, returns the forged frame back to the addresser.
    fn forge_response(f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>) -> Self;

    /// The same as [forge_response](Self::forge_response), but with specified delay.
    fn forge_response_with_delay(
        time: Duration,
        f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>,
    ) -> Self;

    /// Pass the frame to the adressee, but modify it first.
    fn transform_frame(f: Arc<dyn Fn(Self::Incoming) -> Self::Incoming + Send + Sync>) -> Self;

    /// Drops the frame AND drops the connection with both the driver and the cluster.
    fn drop_connection() -> Self;

    /// The same as [drop_connection](Self::drop_connection), but with specified delay.
    fn drop_connection_with_delay(time: Duration) -> Self;

    /// Adds sending the matching frame as feedback using the provided channel.
    /// Modifies the existing `Reaction`.
    ///
    /// The proxy releases the rules lock before sending. If the receiver
    /// changes the rules during notification, the current frame still uses
    /// the reaction selected for it.
    fn with_feedback_when_performed(
        self,
        tx: mpsc::UnboundedSender<(Self::Incoming, Option<TargetShard>)>,
    ) -> Self;
}

#[cpp_contracts_macros::contract(ensures(true))]
fn fmt_reaction(
    f: &mut std::fmt::Formatter<'_>,
    reaction_type: &str,
    to_addressee: &dyn fmt::Debug,
    to_sender: &dyn fmt::Debug,
    drop_connection: &dyn fmt::Debug,
    has_feedback_channel: bool,
) -> std::fmt::Result {
    f.debug_struct(reaction_type)
        .field("to_addressee", to_addressee)
        .field("to_sender", to_sender)
        .field("drop_connection", drop_connection)
        .field(
            "feedback_channel",
            if has_feedback_channel {
                &"Some(<feedback_channel>)"
            } else {
                &"None"
            },
        )
        .finish()
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone)]
pub struct RequestReaction {
    pub to_addressee: Option<Action<RequestFrame, RequestFrame>>,
    pub to_sender: Option<Action<RequestFrame, Result<ResponseFrame, crate::ForgeError>>>,
    pub drop_connection: Option<Option<Duration>>,
    pub feedback_channel: Option<mpsc::UnboundedSender<(RequestFrame, Option<TargetShard>)>>,
}

impl fmt::Debug for RequestReaction {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_reaction(
            f,
            "RequestReaction",
            &self.to_addressee,
            &self.to_sender,
            &self.drop_connection,
            self.feedback_channel.is_some(),
        )
    }
}

#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone)]
pub struct ResponseReaction {
    pub to_addressee: Option<Action<ResponseFrame, ResponseFrame>>,
    pub to_sender: Option<Action<ResponseFrame, RequestFrame>>,
    pub drop_connection: Option<Option<Duration>>,
    pub feedback_channel: Option<mpsc::UnboundedSender<(ResponseFrame, Option<TargetShard>)>>,
}

impl fmt::Debug for ResponseReaction {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_reaction(
            f,
            "ResponseReaction",
            &self.to_addressee,
            &self.to_sender,
            &self.drop_connection,
            self.feedback_channel.is_some(),
        )
    }
}

impl Reaction for RequestReaction {
    type Incoming = RequestFrame;
    type Returning = ResponseFrame;

    #[cpp_contracts_macros::contract(ensures(true))]
    fn noop() -> Self {
        RequestReaction {
            to_addressee: Some(Action {
                delay: None,
                msg_processor: None,
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_frame() -> Self {
        RequestReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn delay(time: Duration) -> Self {
        RequestReaction {
            to_addressee: Some(Action {
                delay: Some(time),
                msg_processor: None,
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn forge_response(f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>) -> Self {
        Self::try_forge_response(None, move |frame| Ok(f(frame)))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn forge_response_with_delay(
        time: Duration,
        f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>,
    ) -> Self {
        Self::try_forge_response(Some(time), move |frame| Ok(f(frame)))
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn transform_frame(f: Arc<dyn Fn(Self::Incoming) -> Self::Incoming + Send + Sync>) -> Self {
        RequestReaction {
            to_addressee: Some(Action {
                delay: None,
                msg_processor: Some(f),
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_connection() -> Self {
        RequestReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: Some(None),
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_connection_with_delay(time: Duration) -> Self {
        RequestReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: Some(Some(time)),
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn with_feedback_when_performed(
        self,
        tx: mpsc::UnboundedSender<(Self::Incoming, Option<TargetShard>)>,
    ) -> Self {
        Self {
            feedback_channel: Some(tx),
            ..self
        }
    }
}

impl RequestReaction {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forge_with_error_lazy(gen_error: Box<dyn Fn() -> DbError + Send + Sync>) -> Self {
        Self::forge_with_error_lazy_delay(gen_error, None)
    }
    /// Generates an error on demand. The proxy reports serialization failures
    /// through [`crate::WorkerError::ErrorResponse`] and closes the connection.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forge_with_error_lazy_delay(
        gen_error: Box<dyn Fn() -> DbError + Send + Sync>,
        delay: Option<Duration>,
    ) -> Self {
        Self::try_forge_response(delay, move |request| {
            ResponseFrame::forged_error(request.params, gen_error(), None)
        })
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forge_with_error(error: DbError) -> Self {
        Self::forge_with_error_and_message(error, None)
    }

    /// Forges a CQL error. The proxy reports serialization failures through
    /// [`crate::WorkerError::ErrorResponse`] and closes the connection.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forge_with_error_and_message(error: DbError, msg: Option<String>) -> Self {
        Self::try_forge_response(None, move |request| {
            ResponseFrame::forged_error(request.params, error.clone(), msg.as_deref())
        })
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn try_forge_response(
        delay: Option<Duration>,
        processor: impl Fn(RequestFrame) -> Result<ResponseFrame, crate::ForgeError>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        RequestReaction {
            to_addressee: None,
            to_sender: Some(Action {
                delay,
                msg_processor: Some(Arc::new(processor)),
            }),
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn forge() -> ResponseForger {
        ResponseForger
    }
}

pub mod example_db_errors {
    use bytes::Bytes;
    use scylla_cql::frame::{
        response::error::{DbError, WriteType},
        types::Consistency,
    };

    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn syntax_error() -> DbError {
        DbError::SyntaxError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn invalid() -> DbError {
        DbError::Invalid
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn already_exists() -> DbError {
        DbError::AlreadyExists {
            keyspace: "proxy".into(),
            table: "worker".into(),
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn function_failure() -> DbError {
        DbError::FunctionFailure {
            keyspace: "proxy".into(),
            function: "fibonacci".into(),
            arg_types: vec!["n".into()],
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn authentication_error() -> DbError {
        DbError::AuthenticationError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unauthorized() -> DbError {
        DbError::Unauthorized
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn config_error() -> DbError {
        DbError::ConfigError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unavailable() -> DbError {
        DbError::Unavailable {
            consistency: Consistency::One,
            required: 2,
            alive: 1,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn overloaded() -> DbError {
        DbError::Overloaded
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn is_bootstrapping() -> DbError {
        DbError::IsBootstrapping
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn truncate_error() -> DbError {
        DbError::TruncateError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn read_timeout() -> DbError {
        DbError::ReadTimeout {
            consistency: Consistency::One,
            received: 2,
            required: 3,
            data_present: true,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn write_timeout() -> DbError {
        DbError::WriteTimeout {
            consistency: Consistency::One,
            received: 2,
            required: 3,
            write_type: WriteType::UnloggedBatch,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn read_failure() -> DbError {
        DbError::ReadFailure {
            consistency: Consistency::One,
            received: 2,
            required: 3,
            data_present: true,
            numfailures: 1,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn write_failure() -> DbError {
        DbError::WriteFailure {
            consistency: Consistency::One,
            received: 2,
            required: 3,
            write_type: WriteType::UnloggedBatch,
            numfailures: 1,
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unprepared() -> DbError {
        DbError::Unprepared {
            statement_id: Bytes::from_static(b"21372137"),
        }
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn server_error() -> DbError {
        DbError::ServerError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn protocol_error() -> DbError {
        DbError::ProtocolError
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn other(num: i32) -> DbError {
        DbError::Other(num)
    }
}

pub struct ResponseForger;

impl ResponseForger {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn syntax_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::syntax_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn invalid(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::invalid())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn already_exists(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::already_exists())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn function_failure(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::function_failure())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn authentication_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::authentication_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unauthorized(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::unauthorized())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn config_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::config_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unavailable(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::unavailable())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn overloaded(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::overloaded())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn is_bootstrapping(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::is_bootstrapping())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn truncate_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::truncate_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn read_timeout(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::read_timeout())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn write_timeout(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::write_timeout())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn read_failure(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::read_failure())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn write_failure(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::write_failure())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn unprepared(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::unprepared())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn server_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::server_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn protocol_error(&self) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::protocol_error())
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn other(&self, num: i32) -> RequestReaction {
        RequestReaction::forge_with_error(example_db_errors::other(num))
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn random_error(&self) -> RequestReaction {
        self.random_error_with_delay(None)
    }
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn random_error_with_delay(&self, delay: Option<Duration>) -> RequestReaction {
        #[cpp_contracts_macros::contract(ensures(true))]
        fn other_error() -> DbError {
            example_db_errors::other(2137)
        }

        static ERRORS: &[fn() -> DbError] = &[
            example_db_errors::invalid,
            example_db_errors::already_exists,
            example_db_errors::function_failure,
            example_db_errors::authentication_error,
            example_db_errors::unauthorized,
            example_db_errors::config_error,
            example_db_errors::unavailable,
            example_db_errors::overloaded,
            example_db_errors::is_bootstrapping,
            example_db_errors::truncate_error,
            example_db_errors::read_timeout,
            example_db_errors::write_timeout,
            example_db_errors::write_failure,
            example_db_errors::unprepared,
            example_db_errors::server_error,
            example_db_errors::protocol_error,
            other_error,
        ];
        RequestReaction::forge_with_error_lazy_delay(
            Box::new(|| {
                ERRORS
                    .choose(&mut rand::rng())
                    .copied()
                    .unwrap_or(example_db_errors::invalid)()
            }),
            delay,
        )
    }
}

impl Reaction for ResponseReaction {
    type Incoming = ResponseFrame;
    type Returning = RequestFrame;

    #[cpp_contracts_macros::contract(ensures(true))]
    fn noop() -> Self {
        ResponseReaction {
            to_addressee: Some(Action {
                delay: None,
                msg_processor: None,
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_frame() -> Self {
        ResponseReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn delay(time: Duration) -> Self {
        ResponseReaction {
            to_addressee: Some(Action {
                delay: Some(time),
                msg_processor: None,
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn forge_response(f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>) -> Self {
        ResponseReaction {
            to_addressee: None,
            to_sender: Some(Action {
                delay: None,
                msg_processor: Some(f),
            }),
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn forge_response_with_delay(
        time: Duration,
        f: Arc<dyn Fn(Self::Incoming) -> Self::Returning + Send + Sync>,
    ) -> Self {
        ResponseReaction {
            to_addressee: None,
            to_sender: Some(Action {
                delay: Some(time),
                msg_processor: Some(f),
            }),
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn transform_frame(f: Arc<dyn Fn(Self::Incoming) -> Self::Incoming + Send + Sync>) -> Self {
        ResponseReaction {
            to_addressee: Some(Action {
                delay: None,
                msg_processor: Some(f),
            }),
            to_sender: None,
            drop_connection: None,
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_connection() -> Self {
        ResponseReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: Some(None),
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn drop_connection_with_delay(time: Duration) -> Self {
        ResponseReaction {
            to_addressee: None,
            to_sender: None,
            drop_connection: Some(Some(time)),
            feedback_channel: None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn with_feedback_when_performed(
        self,
        tx: mpsc::UnboundedSender<(Self::Incoming, Option<TargetShard>)>,
    ) -> Self {
        Self {
            feedback_channel: Some(tx),
            ..self
        }
    }
}

/// Describes what to with the given \<something\> (frame),
/// how to transform it and after what delay.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone)]
pub struct Action<TFrom, TTo> {
    pub delay: Option<Duration>,
    pub msg_processor: Option<Arc<dyn Fn(TFrom) -> TTo + Send + Sync>>,
}

/// A rule describing what actions should the proxy perform
/// with the received request frame and on what conditions.
impl<TFrom, TTo> std::fmt::Debug for Action<TFrom, TTo> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Action")
            .field("delay", &self.delay)
            .field(
                "msg_processor",
                match self.msg_processor {
                    Some(_) => &"Some(<closure>)",
                    None => &"None",
                },
            )
            .finish()
    }
}

/// A rule describing what actions should the proxy perform
/// with the received request frame and on what conditions.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Debug)]
pub struct RequestRule(pub Condition, pub RequestReaction);

/// A rule describing what actions should the proxy perform
/// with the received response frame and on what conditions.
#[cpp_contracts_macros::contract_derives(ensures(true))]
#[derive(Clone, Debug)]
pub struct ResponseRule(pub Condition, pub ResponseReaction);

#[test]
fn condition_case_insensitive_matching() {
    setup_tracing();
    let mut condition_matching =
        Condition::BodyContainsCaseInsensitive(Box::new(*b"cassandra'sInefficiency"));
    let mut condition_nonmatching =
        Condition::BodyContainsCaseInsensitive(Box::new(*b"cassandrasInefficiency"));
    let ctx = EvaluationContext {
        connection_seq_no: 42,
        opcode: FrameOpcode::Request(RequestOpcode::Options),
        frame_body: Bytes::from_static(b"\0\0x{0x223}Cassandra'sINEFFICIENCY\x12\x31"),
        connection_has_events: false,
        executed_query: None,
    };

    assert!(condition_matching.eval(&ctx));
    assert!(!condition_nonmatching.eval(&ctx));
}

#[test]
fn condition_handles_invalid_probabilities_empty_patterns_and_wrong_direction() {
    let mut ctx = EvaluationContext {
        connection_seq_no: 0,
        opcode: FrameOpcode::Request(RequestOpcode::Options),
        frame_body: Bytes::new(),
        connection_has_events: false,
        executed_query: None,
    };
    for probability in [f64::NAN, f64::INFINITY, -0.1, 0.0, 1.1] {
        assert!(!Condition::RandomWithProbability(probability).eval(&ctx));
    }
    assert!(Condition::RandomWithProbability(1.0).eval(&ctx));
    assert!(Condition::BodyContainsCaseSensitive(Box::default()).eval(&ctx));
    assert!(Condition::BodyContainsCaseInsensitive(Box::default()).eval(&ctx));
    assert!(!Condition::ResponseOpcode(ResponseOpcode::Result).eval(&ctx));
    ctx.opcode = FrameOpcode::Response(ResponseOpcode::Result);
    assert!(!Condition::RequestOpcode(RequestOpcode::Options).eval(&ctx));
}
