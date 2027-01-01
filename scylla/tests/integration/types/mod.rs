use crate::utils::create_new_session_builder;
use scylla::client::session::Session;
use scylla::policies::timestamp_generator::MonotonicTimestampGenerator;
use std::sync::Arc;

mod cql_collections;
mod cql_types;
mod cql_value;

// These round trips overwrite the same cell. Successive coordinators can
// assign equal or decreasing timestamps, leaving the previous value visible.
async fn session_for_overwrites() -> Session {
    create_new_session_builder()
        .timestamp_generator(Arc::new(MonotonicTimestampGenerator::new()))
        .build()
        .await
        .unwrap()
}
