use std::collections::HashMap;

use crate::frame::request::query::PagingStateResponse;
use crate::frame::response::{NonErrorResponse, Response};
use bytes::Bytes;
use tracing::error;
use uuid::Uuid;

use crate::errors::RequestAttemptError;
use crate::frame::response::{self, result};
use crate::response::query_result::QueryResult;

pub(crate) struct QueryResponse {
    pub(crate) response: Response,
    pub(crate) tracing_id: Option<Uuid>,
    pub(crate) warnings: Box<[String]>,
    // This is not exposed to user (yet?)
    #[expect(
        clippy::box_collection,
        reason = "keeps the response, moved through several layers, small; the payload is rarely present"
    )]
    pub(crate) custom_payload: Option<Box<HashMap<String, Bytes>>>,
}

// A QueryResponse in which response can not be Response::Error
pub(crate) struct NonErrorQueryResponse {
    pub(crate) response: NonErrorResponse,
    pub(crate) tracing_id: Option<Uuid>,
    pub(crate) warnings: Box<[String]>,
}

impl QueryResponse {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn into_non_error_query_response(
        self,
    ) -> Result<NonErrorQueryResponse, RequestAttemptError> {
        let response = self.response.into_non_error_response()?;
        // PREPARED belongs to PREPARE alone. Neither a QueryResult nor a
        // pager may report it as a successful statement with no rows.
        if matches!(
            response,
            NonErrorResponse::Result(result::Result::Prepared(_))
        ) {
            return Err(RequestAttemptError::UnexpectedResponse(
                response.to_response_kind(),
            ));
        }
        Ok(NonErrorQueryResponse {
            response,
            tracing_id: self.tracing_id,
            warnings: self.warnings,
        })
    }
}

impl NonErrorQueryResponse {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn as_set_keyspace(&self) -> Option<&result::SetKeyspace> {
        match &self.response {
            NonErrorResponse::Result(result::Result::SetKeyspace(sk)) => Some(sk),
            _ => None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn as_schema_change(&self) -> Option<&result::SchemaChange> {
        match &self.response {
            NonErrorResponse::Result(result::Result::SchemaChange(sc)) => Some(sc),
            _ => None,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn into_query_result_and_paging_state<C>(
        self,
        request_coordinator: C,
    ) -> Result<(QueryResult<C>, PagingStateResponse), RequestAttemptError> {
        let Self {
            response,
            tracing_id,
            warnings,
        } = self;
        let (raw_rows, paging_state_response) = match response {
            NonErrorResponse::Result(result::Result::Rows((rs, paging_state_response))) => {
                (Some(rs), paging_state_response)
            }
            NonErrorResponse::Result(_) => (None, PagingStateResponse::NoMorePages),
            _ => {
                return Err(RequestAttemptError::UnexpectedResponse(
                    response.to_response_kind(),
                ));
            }
        };

        Ok((
            QueryResult::new(request_coordinator, raw_rows, tracing_id, warnings),
            paging_state_response,
        ))
    }

    /// Converts an unpaged result, rejecting any unconsumed paging state.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn into_query_result<C>(
        self,
        request_coordinator: C,
    ) -> Result<QueryResult<C>, RequestAttemptError> {
        let (result, paging_state) =
            self.into_query_result_and_paging_state(request_coordinator)?;

        if !paging_state.finished() {
            error!(
                "Internal driver API misuse or a server bug: nonfinished paging state\
                would be discarded by `NonErrorQueryResponse::into_query_result`"
            );
            return Err(RequestAttemptError::NonfinishedPagingState);
        }

        Ok(result)
    }

}

pub(crate) enum NonErrorStartupResponse {
    Ready,
    Authenticate(response::authenticate::Authenticate),
}

pub(crate) enum NonErrorAuthResponse {
    AuthChallenge(response::authenticate::AuthChallenge),
    AuthSuccess(response::authenticate::AuthSuccess),
}
