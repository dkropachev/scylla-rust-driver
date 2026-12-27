use std::{sync::Arc, time::Duration};

use scylla::{
    client::{execution_profile::ExecutionProfile, session_builder::SessionBuilder},
    errors::ExecutionError,
    statement::{
        Statement,
        batch::{Batch, BatchType},
    },
};
use scylla_proxy::{
    Condition, ProxyError, Reaction as _, RequestOpcode, RequestReaction, RequestRule, WorkerError,
};
use std::assert_matches;

use crate::utils::{setup_tracing, test_with_3_node_cluster};

#[tokio::test]
async fn test_request_timeout() {
    setup_tracing();

    let res = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |proxy_uris, translation_map, mut running_proxy| {
            let short_timeout = Duration::from_millis(1);
            let very_long_timeout = Duration::from_secs(10000);
            let query_str = "SELECT host_id FROM system.local WHERE key='local'";

            let create_session_builder = || {
                SessionBuilder::new()
                    .known_node(proxy_uris[0].as_str())
                    .address_translator(Arc::new(translation_map.clone()))
            };

            running_proxy.running_nodes.iter_mut().for_each(|node| {
                node.change_request_rules(Some(vec![
                    RequestRule(
                        Condition::any([
                            Condition::RequestOpcode(RequestOpcode::Query),
                            Condition::RequestOpcode(RequestOpcode::Execute),
                            Condition::RequestOpcode(RequestOpcode::Batch),
                        ])
                            .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                        RequestReaction::delay(10 * short_timeout)
                    )
                ]));
            });

            let session = create_session_builder()
                .build()
                .await
                .unwrap();

            // Case 1: per-statement timeouts.
            {
                let mut query: Statement = Statement::new(query_str);
                query.set_request_timeout(Some(short_timeout));
                match session.query_unpaged(query, &[]).await {
                    Ok(_) => panic!("the query should have failed due to a client-side timeout"),
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                }

                let mut batch: Batch = Batch::new(BatchType::Logged);
                batch.set_request_timeout(Some(short_timeout));
                match session.batch(&batch, &[][..] as &[()]).await {
                    Ok(_) => panic!("the batch should have failed due to a client-side timeout"),
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                }

                let mut prepared = session
                    .prepare(query_str)
                    .await
                    .unwrap();

                prepared.set_request_timeout(Some(short_timeout));
                match session.execute_unpaged(&prepared, &[]).await {
                    Ok(_) => {
                        panic!("the prepared query should have failed due to a client-side timeout")
                    }
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                };
            }

            // Case 2: tight session-level timeout, overridden by per-statement long timeouts.
            {
                let fast_timeouting_profile = ExecutionProfile::builder()
                    .request_timeout(Some(short_timeout))
                    .build();

                // Although this `clone()` looks suspicious, it is necessary to get an owned handle to the profile
                // in order to call `map_to_another_profile()`, which requires a mutable reference.
                // The profile handle itself is just a reference-counted pointer, so cloning it is cheap,
                // and the remapping affects the session too.
                session.get_default_execution_profile_handle().clone().map_to_another_profile(fast_timeouting_profile);

                let mut query = Statement::new(query_str);

                match session.query_unpaged(query.clone(), &[]).await {
                    Ok(_) => panic!("the query should have failed due to a client-side timeout"),
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                };

                query.set_request_timeout(Some(very_long_timeout));

                session.query_unpaged(query, &[]).await.expect(
                    "the query should have not failed, because no client-side timeout was specified",
                );

                let mut batch: Batch = Batch::new(BatchType::Logged);
                match session.batch(&batch, &[][..] as &[()]).await {
                    Ok(_) => panic!("the batch should have failed due to a client-side timeout"),
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                }

                batch.set_request_timeout(Some(very_long_timeout));
                session.batch(&batch, &[][..] as &[()]).await.expect("the batch should have not failed, because no client-side timeout was specified");

                let mut prepared = session
                    .prepare(query_str)
                    .await
                    .unwrap();

                match session.execute_unpaged(&prepared, &[]).await {
                    Ok(_) => {
                        panic!("the prepared query should have failed due to a client-side timeout")
                    }
                    Err(e) => assert_matches!(e, ExecutionError::RequestTimeout(_)),
                };

                prepared.set_request_timeout(Some(very_long_timeout));

                session.execute_unpaged(&prepared, &[]).await.expect("the prepared query should have not failed, because no client-side timeout was specified");
            }
            running_proxy
        }
    ).await;

    match res {
        Ok(()) => (),
        Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(err) => panic!("{}", err),
    }
}

#[tokio::test]
async fn session_limits_cover_preparation_and_repeated_unprepared_batches() {
    use scylla::client::session::ExecutionLimits;
    use scylla::errors::{DbError, PrepareError, RequestAttemptError};

    setup_tracing();
    let result = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |addresses, translation, mut proxy| {
            let builder = || {
                SessionBuilder::new()
                    .known_node(addresses[0].as_str())
                    .address_translator(Arc::new(translation.clone()))
            };
            let ordinary = builder().build().await.unwrap();
            let duration = Duration::from_secs(1);
            let limited = builder()
                .execution_limits(ExecutionLimits {
                    max_request_duration: Some(duration),
                    max_retries: Some(1),
                    orphan_lifetime: Some(Duration::from_secs(5)),
                })
                .build()
                .await
                .unwrap();

            let query = "SELECT host_id FROM system.local WHERE key='local'";
            ordinary.query_unpaged(query, &[]).await.unwrap();
            let prepared = limited.prepare(query).await.unwrap();

            // The proxy answers every BATCH before it sees a database. PREPARE
            // still goes through to the cluster to exercise real repreparation.
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let statement_id = prepared.get_id().clone();
            for node in &mut proxy.running_nodes {
                node.change_request_rules(Some(vec![RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Batch),
                    RequestReaction::forge_with_error(DbError::Unprepared {
                        statement_id: statement_id.clone(),
                    })
                    .with_feedback_when_performed(tx.clone()),
                )]));
            }
            let mut batch = Batch::default();
            batch.append_statement(prepared);
            assert_matches!(
                limited.batch(&batch, ((),)).await,
                Err(ExecutionError::LastAttemptError(RequestAttemptError::DbError(
                    DbError::Unprepared { .. }, _
                )))
            );
            for _ in 0..2 {
                rx.try_recv().unwrap();
            }
            assert!(rx.try_recv().is_err());

            // Standalone PREPARE has no execution-profile runner timeout.
            // A longer statement timeout cannot disable the outer clock.
            for node in &mut proxy.running_nodes {
                node.change_request_rules(Some(vec![RequestRule(
                    Condition::any([
                        Condition::RequestOpcode(RequestOpcode::Prepare),
                        Condition::RequestOpcode(RequestOpcode::Query),
                    ])
                    .and(Condition::not(Condition::ConnectionRegisteredAnyEvent)),
                    RequestReaction::drop_frame(),
                )]));
            }
            let mut statement = Statement::new(query);
            statement.set_request_timeout(Some(duration * 20));
            assert_matches!(
                tokio::time::timeout(duration * 10, limited.prepare(statement.clone())).await.unwrap(),
                Err(PrepareError::RequestTimeout(d)) if d == duration
            );
            assert_matches!(
                tokio::time::timeout(duration * 10, limited.query_unpaged(statement, &[])).await.unwrap(),
                Err(ExecutionError::RequestTimeout(d)) if d == duration
            );
            proxy
        },
    )
    .await;
    match result {
        Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(error) => panic!("{error}"),
    }
}

#[tokio::test]
async fn public_completion_across_admission_reader_failure_and_postprocessing() {
    use scylla::client::session::ExecutionLimits;
    use scylla::errors::RequestAttemptError;
    use scylla::policies::retry::FallthroughRetryPolicy;

    setup_tracing();
    let result = test_with_3_node_cluster(
        scylla_proxy::ShardAwareness::QueryNode,
        async move |addresses, translation, mut proxy| {
            const QUERY: &str = "SELECT key FROM system.local WHERE key=?";
            const LIMIT: Duration = Duration::from_secs(2);
            let profile = ExecutionProfile::builder()
                .retry_policy(Arc::new(FallthroughRetryPolicy))
                .request_timeout(None)
                .build();
            let session = SessionBuilder::new()
                .known_node(addresses[0].as_str())
                .address_translator(Arc::new(translation))
                .default_execution_profile_handle(profile.into_handle())
                .execution_limits(ExecutionLimits {
                    max_request_duration: Some(LIMIT),
                    ..Default::default()
                })
                .build()
                .await
                .unwrap();

            // Dropping an unpolled future must not even convert the statement.
            struct NeverAdmitted;
            impl From<NeverAdmitted> for Statement {
                fn from(_: NeverAdmitted) -> Self {
                    panic!("cancelled call entered admission")
                }
            }
            drop(session.query_unpaged(NeverAdmitted, ()));

            let cold = session.query_unpaged(QUERY, ("local",)).await.unwrap();
            let prepared = session.prepare(QUERY).await.unwrap();
            let warm = session
                .execute_unpaged(&prepared, ("local",))
                .await
                .unwrap();
            for result in [cold, warm] {
                let (key,) = result
                    .into_rows_result()
                    .unwrap()
                    .single_row::<(String,)>()
                    .unwrap();
                assert_eq!(key, "local");
            }

            let (tx, mut received) = tokio::sync::mpsc::unbounded_channel();
            for node in &mut proxy.running_nodes {
                node.change_request_rules(Some(vec![RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Prepare).and(
                        Condition::BodyContainsCaseSensitive(QUERY.as_bytes().into()),
                    ),
                    RequestReaction::drop_frame().with_feedback_when_performed(tx.clone()),
                )]));
            }
            // A query with bound values must prepare before the first page.
            // Cancel while waiting there. No result or late reply is needed.
            let mut pending = Box::pin(session.query_iter(QUERY, ("local",)));
            tokio::select! {
                frame = received.recv() => { frame.unwrap(); }
                _ = &mut pending => panic!("preparation finished without a reply"),
            }
            drop(pending);

            for node in &mut proxy.running_nodes {
                node.change_request_rules(Some(vec![RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Execute),
                    RequestReaction::drop_connection(),
                )]));
            }
            assert_matches!(
                session.execute_unpaged(&prepared, ("local",)).await,
                Err(ExecutionError::LastAttemptError(
                    RequestAttemptError::BrokenConnectionError(_)
                ))
            );

            // A real SET_KEYSPACE response completes the statement runner.
            // Silence only the subsequent quoted USE fanout.
            let (tx, mut observed) = tokio::sync::mpsc::unbounded_channel();
            for node in &mut proxy.running_nodes {
                node.change_request_rules(Some(vec![RequestRule(
                    Condition::RequestOpcode(RequestOpcode::Query).and(
                        Condition::BodyContainsCaseSensitive(br#"USE "system""#.as_slice().into()),
                    ),
                    RequestReaction::drop_frame().with_feedback_when_performed(tx.clone()),
                )]));
            }
            assert_matches!(
                tokio::time::timeout(LIMIT * 5, session.query_unpaged("USE system", ()))
                    .await
                    .unwrap(),
                Err(ExecutionError::RequestTimeout(LIMIT))
            );
            observed
                .try_recv()
                .expect("the runner must have returned before expiry");
            assert_eq!(session.get_keyspace().as_deref().unwrap(), "system");
            proxy
        },
    )
    .await;
    match result {
        Ok(()) | Err(ProxyError::Worker(WorkerError::DriverDisconnected(_))) => (),
        Err(error) => panic!("{error}"),
    }
}
