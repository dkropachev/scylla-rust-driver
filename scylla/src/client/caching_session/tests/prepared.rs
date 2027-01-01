use super::*;
use crate::errors::{DbError, ExecutionError, RequestAttemptError};
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_misses_preserve_capacity_and_owned_handles() {
    let (address, proxy, prepares) = make_test_table_proxy().await;
    let cache: Arc<CachingSession> = Arc::new(CachingSession::from(
        connect(address).await,
        1usize.try_into().unwrap(),
    ));
    let start = Arc::new(tokio::sync::Barrier::new(12));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..12 {
        let cache = cache.clone();
        let start = start.clone();
        tasks.spawn(async move {
            let text = format!("{SELECT_FROM_TEST_TABLE} WHERE a = {i}");
            start.wait().await;
            let prepared = cache
                .add_prepared_statement(&Statement::new(&text))
                .await
                .unwrap();
            assert!(cache.cache.len() <= 1);
            (prepared, text)
        });
    }
    let handles = tasks.join_all().await;
    assert_eq!(cache.cache.len(), 1);
    assert_eq!(prepares.len(), 12);
    for (prepared, text) in handles {
        assert_eq!(prepared.get_statement(), text);
        cache
            .get_session()
            .execute_unpaged(&prepared, ())
            .await
            .unwrap();
    }
    let _ = proxy.finish().await;
}

#[derive(Clone, Copy, Debug)]
enum Scenario {
    WrongErrorId,
    NewStatementId,
    Reordered,
    Retyped,
    NewColumns,
    NoColumns,
    Repeated,
}

#[tokio::test]
async fn invalidation_checks_identity_before_replaying_the_same_bytes() {
    use Scenario::*;
    for case in [
        WrongErrorId,
        NewStatementId,
        Reordered,
        Retyped,
        NewColumns,
        NoColumns,
        Repeated,
    ] {
        let (sent, mut received) = mpsc::unbounded_channel();
        let prepares = Arc::new(AtomicUsize::new(0));
        let count = prepares.clone();
        let (address, proxy) = make_proxy(vec![
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Prepare).and(
                    Condition::BodyContainsCaseSensitive(b"test_table"[..].into()),
                ),
                RequestReaction::forge_response(Arc::new(move |frame: RequestFrame| {
                    let again = count.fetch_add(1, Ordering::Relaxed) > 0;
                    let mut markers = test_table_col_specs();
                    let mut id: &[u8] = b"one";
                    let mut result = test_table_col_specs().to_vec();
                    if again {
                        match case {
                            NewStatementId => id = b"two",
                            Reordered => markers.swap(0, 1),
                            Retyped => {
                                markers[1] = ColumnSpec::borrowed(
                                    "b",
                                    ColumnType::Native(NativeType::Float),
                                    TableSpec::borrowed("ks", "test_table"),
                                )
                            }
                            NewColumns => result.swap(0, 1),
                            NoColumns => result.clear(),
                            _ => (),
                        }
                    }
                    ResponseFrame::forged_prepared(frame.params, id, &markers, &result).unwrap()
                })),
            ),
            RequestRule(
                Condition::RequestOpcode(RequestOpcode::Execute),
                RequestReaction::forge_with_error(DbError::Unprepared {
                    statement_id: if matches!(case, WrongErrorId) {
                        "other"
                    } else {
                        "one"
                    }
                    .into(),
                })
                .with_feedback_when_performed(sent),
            ),
        ])
        .await;
        let session = connect(address).await;
        let mut handle = session
            .prepare("SELECT * FROM test_table WHERE a=? AND b=?")
            .await
            .unwrap();
        handle.set_use_cached_result_metadata(true);
        let original = handle.get_current_result_set_col_specs();
        let bound = handle.clone().bind(&(17_i32, 43_i32)).unwrap();
        let error = session.execute_bound_unpaged(&bound).await.unwrap_err();
        let ExecutionError::LastAttemptError(error) = error else {
            panic!("unexpected error for {case:?}: {error:?}");
        };
        match case {
            NewStatementId => assert!(matches!(
                error,
                RequestAttemptError::RepreparedIdChanged { .. }
            )),
            Reordered | Retyped => assert!(matches!(
                error,
                RequestAttemptError::RepreparedMetadataChanged
            )),
            _ => assert!(matches!(
                error,
                RequestAttemptError::DbError(DbError::Unprepared { .. }, _)
            )),
        }
        assert_eq!(
            prepares.load(Ordering::Relaxed),
            if matches!(case, WrongErrorId) { 1 } else { 2 }
        );
        let sends = if matches!(case, Repeated | NewColumns | NoColumns) {
            2
        } else {
            1
        };
        for i in 0..sends {
            let (frame, _) = received.try_recv().unwrap();
            let Request::Execute(request) =
                frame.deserialize(&ProtocolFeatures::default()).unwrap()
            else {
                panic!("expected EXECUTE");
            };
            assert_eq!(request.id.as_ref(), b"one");
            assert_eq!(
                request.parameters.skip_metadata,
                i == 0 || !matches!(case, NoColumns)
            );
            let cells: Vec<_> = request
                .parameters
                .values
                .iter()
                .map(|v| i32::from_be_bytes(v.as_value().unwrap().try_into().unwrap()))
                .collect();
            assert_eq!(cells, [17, 43]);
        }
        assert!(received.try_recv().is_err());
        let current = handle.get_current_result_set_col_specs();
        assert_eq!(original.get().as_slice()[0].name(), "a");
        assert_eq!(
            current.get().as_slice().first().map(|spec| spec.name()),
            match case {
                NoColumns => None,
                NewColumns => Some("b"),
                _ => Some("a"),
            }
        );
        let _ = proxy.finish().await;
    }
}
