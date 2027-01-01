//! Independent v4 peer for the production statement and router paths.

use super::*;
use bytes::BufMut;
use tokio::io::{AsyncReadExt, DuplexStream};

async fn connection() -> (Connection, DuplexStream) {
    crate::test_utils::setup_tracing();
    let (stream, peer) = tokio::io::duplex(1024);
    let (conn, _errors) = Connection::new_with_transport(
        stream,
        "127.0.0.1:9042".parse().unwrap(),
        HostConnectionConfig::default(),
        None,
    )
    .await
    .unwrap();
    (conn, peer)
}

// Compare the actual wire data, independently of the driver's decoders.
async fn exchange<T>(
    peer: &mut DuplexStream,
    request: impl Future<Output = T>,
    expected: (u8, u8, &[u8]),
    reply: Option<(u8, u8, &[u8])>,
) -> T {
    let server = answer(peer, expected, reply);
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(request, server).0
    })
    .await
    .unwrap()
}

async fn answer(
    peer: &mut DuplexStream,
    expected: (u8, u8, &[u8]),
    reply: Option<(u8, u8, &[u8])>,
) {
    let stream = read_request(peer, expected).await;
    if let Some((opcode, flags, data)) = reply {
        respond(peer, stream, opcode, flags, data).await;
    } else {
        // Disconnect only after consuming the whole message.
        peer.shutdown().await.unwrap();
    }
}

async fn read_request(peer: &mut DuplexStream, expected: (u8, u8, &[u8])) -> [u8; 2] {
    let mut header = [0; 9];
    peer.read_exact(&mut header).await.unwrap();
    let (opcode, flags, body) = expected;
    assert_eq!((header[0], header[4], header[1]), (4, opcode, flags));
    let n = u32::from_be_bytes(header[5..].try_into().unwrap()) as usize;
    assert_eq!(n, body.len());
    let mut actual = vec![0; n];
    peer.read_exact(&mut actual).await.unwrap();
    assert_eq!(actual, body);
    [header[2], header[3]]
}

async fn respond(peer: &mut DuplexStream, stream: [u8; 2], opcode: u8, flags: u8, data: &[u8]) {
    let mut response = vec![0x84, flags, stream[0], stream[1], opcode];
    response.put_u32(data.len().try_into().unwrap());
    response.extend(data);
    peer.write_all(&response).await.unwrap();
}

const VOID: &[u8] = &[0, 0, 0, 1];
const SPEC: &[u8] = b"\x00\x02ks\x00\x01t\x00\x01v\x00\x09"; // ks.t.v int

fn prepared(id: u8) -> Vec<u8> {
    prepared_with_spec(id, SPEC)
}

fn prepared_with_spec(id: u8, spec: &[u8]) -> Vec<u8> {
    let mut data = vec![0, 0, 0, 4, 0, 1, id];
    data.put_i32(1); // global table
    data.put_i32(1); // bind markers
    data.put_i32(0); // partition key indices
    data.extend(spec);
    data.extend([0; 8]); // no result columns
    data
}

fn text(sql: &str) -> Vec<u8> {
    let mut data = Vec::new();
    data.put_u32(sql.len().try_into().unwrap());
    data.extend(sql.as_bytes());
    data
}

#[tokio::test(start_paused = true)]
async fn query_preserves_rows_extensions_and_distinguishes_failures() {
    let (conn, mut peer) = connection().await;
    let mut query = Statement::new("SELECT v FROM ks.t");
    query.set_tracing(true);
    query.set_consistency(Consistency::One);
    let mut expected = text(&query.contents);
    expected.extend([0, 1, 0]);
    let request = (7, 2, expected.as_slice());
    let mut rows = vec![42; 16];
    rows.extend(b"\0\x02\0\x01a\0\x02bc");
    rows.put_i32(2); // ROWS
    rows.put_i32(1); // global table
    rows.put_i32(1);
    let cut = rows.len();
    rows.extend(SPEC);
    rows.put_i32(1);
    rows.put_i32(4);
    rows.put_i32(-81);
    let result = exchange(
        &mut peer,
        conn.query_unpaged(&query),
        request,
        Some((8, 10, &rows)),
    )
    .await
    .unwrap();
    assert_eq!(result.tracing_id(), Some(Uuid::from_bytes([42; 16])));
    assert_eq!(result.warnings().collect::<Vec<_>>(), ["a", "bc"]);
    let result = result.into_rows_result().unwrap();
    assert_eq!(result.column_specs().get_by_index(0).unwrap().name(), "v");
    assert_eq!(result.single_row::<(i32,)>().unwrap(), (-81,));

    let truncated = &rows[cut - 12..cut + 1];
    let next = async |peer: &mut DuplexStream, reply: Option<(u8, u8, &[u8])>| {
        exchange(peer, conn.query_unpaged(&query), request, reply).await
    };
    assert!(matches!(
        next(&mut peer, Some((8, 0, truncated))).await,
        Err(RequestAttemptError::CqlResultParseError(_))
    ));
    assert!(matches!(
        next(&mut peer, Some((8, 0, &prepared(11)))).await,
        Err(RequestAttemptError::UnexpectedResponse(
            response::CqlResponseKind::Result
        ))
    ));
    let denied = next(&mut peer, Some((0, 0, b"\0\0\x22\0\0\x03bad"))).await;
    assert!(
        matches!(denied, Err(RequestAttemptError::DbError(DbError::Invalid, msg)) if msg == "bad")
    );
    next(&mut peer, Some((8, 0, VOID)))
        .await
        .unwrap()
        .result_not_rows()
        .unwrap();
    assert!(matches!(
        next(&mut peer, None).await,
        Err(RequestAttemptError::BrokenConnectionError(_))
    ));
}

#[tokio::test(start_paused = true)]
async fn execute_and_mixed_batch_preserve_binding_order_and_options() {
    let (conn, mut peer) = connection().await;
    let mut query = Statement::new("INSERT INTO ks.t (v) VALUES (?)");
    query.set_timestamp(Some(-43));
    query.set_tracing(true);
    let ps = exchange(
        &mut peer,
        conn.prepare(&query),
        (9, 2, &text(&query.contents)),
        Some((8, 0, &prepared(11))),
    )
    .await
    .unwrap();
    let args = ExecuteArgs {
        attempts: Default::default(),
        prepared_statement: &ps,
        values: &ps.serialize_values(&(17_i32,)).unwrap(),
        consistency: Consistency::Quorum,
        serial_consistency: Some(SerialConsistency::LocalSerial),
        page_size: Some(PageSize::new(29).unwrap()),
        paging_state: &PagingState::new_from_raw_bytes([31, 32]),
        tablet_block_hint: 44,
    };
    let mut expected = vec![0, 1, 11, 0, 4, 0x3d, 0, 1]; // id, QUORUM, flags, one value
    expected.put_i32(4);
    expected.put_i32(17);
    expected.put_i32(29);
    expected.extend([0, 0, 0, 2, 31, 32, 0, 9]);
    expected.put_i64(-43);
    let result = exchange(
        &mut peer,
        conn.execute_raw_with_consistency(&args),
        (10, 2, &expected),
        Some((8, 0, VOID)),
    )
    .await
    .unwrap();
    assert!(matches!(
        result.response,
        Response::Result(result::Result::Void)
    ));

    let mut batch = Batch::new(batch::BatchType::Unlogged);
    batch.set_timestamp(Some(99));
    let literal = "INSERT INTO ks.t (v) VALUES (20)";
    batch.append_statement(ps);
    batch.append_statement(Statement::new(literal));
    batch.append_statement(Statement::new(
        "INSERT INTO ks.t (v) VALUES (?) USING TTL 60",
    ));
    let mut expected = vec![1, 0, 3, 1, 0, 1, 11, 0, 1]; // UNLOGGED, 3 statements, prepared 11
    expected.put_i32(4);
    expected.put_i32(19);
    expected.push(0);
    expected.extend(text(literal));
    expected.extend([0, 0, 1, 0, 1, 12, 0, 1]); // zero values, prepared 12
    expected.put_i32(4);
    expected.put_i32(21);
    expected.extend([0, 1, 0x30, 0, 8]);
    expected.put_i64(99);
    let request = conn.batch_with_consistency(
        &batch,
        ((19_i32,), (), (21_i32,)),
        Consistency::One,
        Some(SerialConsistency::Serial),
        batch::BatchRoutingHint::without_routing_statement(),
        Default::default(),
    );
    let server = async {
        let prepare = text("INSERT INTO ks.t (v) VALUES (?) USING TTL 60");
        answer(&mut peer, (9, 0, &prepare), Some((8, 0, &prepared(12)))).await;
        answer(
            &mut peer,
            (13, 0, &expected),
            Some((0, 0, b"\0\0\x22\0\0\x03bad")),
        )
        .await;
    };
    let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(request, server)
    })
    .await
    .unwrap();
    assert!(
        matches!(outcome, Err(RequestAttemptError::DbError(DbError::Invalid, msg)) if msg == "bad")
    );
}

#[tokio::test(start_paused = true)]
async fn empty_and_maximum_batch_counts_are_encoded_exactly() {
    let (conn, mut peer) = connection().await;
    for (kind, tag, count) in [
        (batch::BatchType::Counter, 2, 0_u16),
        (batch::BatchType::Logged, 0, u16::MAX),
    ] {
        let mut batch = Batch::new(kind);
        let mut expected = vec![tag];
        expected.put_u16(count);
        for _ in 0..count {
            batch.append_statement(Statement::new("A"));
            expected.extend([0, 0, 0, 0, 1, b'A', 0, 0]);
        }
        expected.extend([0, 1, 0]);
        let request = conn.batch_with_consistency(
            &batch,
            vec![(); usize::from(count)],
            Consistency::One,
            None,
            batch::BatchRoutingHint::without_routing_statement(),
            Default::default(),
        );
        let result = exchange(&mut peer, request, (13, 0, &expected), Some((8, 0, VOID)))
            .await
            .unwrap();
        assert!(matches!(
            result.response,
            Response::Result(result::Result::Void)
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn cancelled_write_cannot_publish_its_reply_to_a_live_query() {
    let (conn, mut peer) = connection().await;
    let mut write = Statement::new("UPDATE ks.t SET v = 42 WHERE k = 1");
    write.set_consistency(Consistency::One);
    let mut body = text(&write.contents);
    body.extend([0, 1, 0]);
    tokio::time::timeout(Duration::from_secs(10), async {
        // Both stream generations have crossed the wire before either
        // response arrives. Only the second operation still has a caller.
        let cancelled = tokio::select! {
            _ = conn.query_unpaged(&write) => panic!("completed without a reply"),
            id = read_request(&mut peer, (7, 0, &body)) => id,
        };
        let server = async {
            let live = read_request(&mut peer, (7, 0, &body)).await;
            assert_ne!(live, cancelled);
            respond(&mut peer, cancelled, 8, 0, VOID).await;
            respond(&mut peer, live, 0, 0, b"\0\0\x22\0\0\x04live").await;
        };
        let (outcome, ()) = tokio::join!(conn.query_unpaged(&write), server);
        assert!(matches!(outcome, Err(RequestAttemptError::DbError(DbError::Invalid, msg)) if msg == "live"));
    })
    .await
    .unwrap();
}

// Prepare a statement with two int markers in the order (v, k), not map order.
fn prepared_pair(id: u8) -> Vec<u8> {
    let mut data = vec![0, 0, 0, 4, 0, 1, id];
    data.put_i32(1); // global table
    data.put_i32(2);
    data.put_i32(1); // one partition key column
    data.put_u16(1); // k
    data.extend(SPEC);
    data.extend(b"\0\x01k\0\x09");
    data.extend([0; 8]);
    data
}

const UNPREPARED_11: &[u8] = b"\0\0\x25\0\0\x03bad\0\x01\x0b";

#[tokio::test(start_paused = true)]
async fn execute_preserves_named_bindings_and_rejects_changed_id() {
    use std::collections::BTreeMap;
    let (conn, mut peer) = connection().await;
    let query = Statement::new("UPDATE ks.t SET v = ? WHERE k = ?");
    let prepare = text(&query.contents);
    let ps = exchange(
        &mut peer,
        conn.prepare(&query),
        (9, 0, &prepare),
        Some((8, 0, &prepared_pair(11))),
    )
    .await
    .unwrap();
    assert!(ps.clone().bind(&(17_i32,)).is_err());
    assert!(ps.clone().bind(&(17_i32, 23_i32, 29_i32)).is_err());
    let bound = ps
        .bind(&BTreeMap::from([("k", 23_i32), ("v", 17_i32)]))
        .unwrap();
    let args = ExecuteArgs {
        attempts: Default::default(),
        prepared_statement: bound.prepared(),
        values: &bound.values,
        consistency: Consistency::One,
        serial_consistency: None,
        page_size: None,
        paging_state: &PagingState::start(),
        tablet_block_hint: 0,
    };
    let mut execute = vec![0, 1, 11, 0, 1, 1, 0, 2];
    for value in [17, 23] {
        execute.put_i32(4);
        execute.put_i32(value);
    }

    for id in [11, 12] {
        let server = async {
            answer(&mut peer, (10, 0, &execute), Some((0, 0, UNPREPARED_11))).await;
            answer(
                &mut peer,
                (9, 0, &prepare),
                Some((8, 0, &prepared_pair(id))),
            )
            .await;
            if id == 11 {
                answer(&mut peer, (10, 0, &execute), Some((8, 0, VOID))).await;
            }
        };
        let (outcome, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(conn.execute_raw_with_consistency(&args), server)
        })
        .await
        .unwrap();
        if id == 11 {
            assert!(matches!(
                outcome.unwrap().response,
                Response::Result(result::Result::Void)
            ));
        } else {
            assert!(
                matches!(outcome, Err(RequestAttemptError::RepreparedIdChanged {
                expected_id, reprepared_id, statement
            }) if expected_id == [11] && reprepared_id == [12] && statement == query.contents)
            );
        }
        assert_eq!(bound.prepared().get_id().as_ref(), &[11]);
    }
}

#[tokio::test(start_paused = true)]
async fn out_of_order_pages_keep_their_rows_and_continuations() {
    use crate::response::PagingStateResponse;
    let (conn, mut peer) = connection().await;
    let queries = [
        Statement::new("SELECT v FROM ks.t WHERE k = 1"),
        Statement::new("SELECT v FROM ks.t WHERE k = 2"),
    ];
    let query = |index: usize, state| {
        conn.query_raw_with_consistency(
            &queries[index],
            Consistency::One,
            None,
            Some(PageSize::new(1).unwrap()),
            state,
        )
    };
    let request = |index: usize, token: Option<u8>| {
        let mut data = text(&queries[index].contents);
        data.extend([0, 1, if token.is_some() { 0x0c } else { 0x04 }]);
        data.put_i32(1);
        if let Some(token) = token {
            data.put_i32(1);
            data.push(token);
        }
        data
    };
    let rows = |value: i32, token: Option<u8>| {
        let mut data = Vec::new();
        data.put_i32(2);
        data.put_i32(if token.is_some() { 3 } else { 1 }); // global table, optionally more pages
        data.put_i32(1);
        if let Some(token) = token {
            data.put_i32(1);
            data.push(token);
        }
        data.extend(SPEC);
        data.put_i32(1);
        data.put_i32(4);
        data.put_i32(value);
        data
    };
    let server = async {
        let first = read_request(&mut peer, (7, 0, &request(0, None))).await;
        let second = read_request(&mut peer, (7, 0, &request(1, None))).await;
        assert_ne!(first, second);
        respond(&mut peer, second, 8, 0, &rows(20, Some(72))).await;
        respond(&mut peer, first, 8, 0, &rows(10, Some(71))).await;
    };
    let (first, second, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(biased; query(0, PagingState::start()), query(1, PagingState::start()), server)
    })
    .await
    .unwrap();

    for (index, reply, value, token) in [(0, first, 10, 71), (1, second, 20, 72)] {
        let (result, continuation) = reply
            .unwrap()
            .into_non_error_query_response()
            .unwrap()
            .into_query_result_and_paging_state(())
            .unwrap();
        let rows_result = result.into_rows_result().unwrap();
        assert!(rows_result.single_row::<(String,)>().is_err());
        assert_eq!(rows_result.single_row::<(i32,)>().unwrap(), (value,));
        let PagingStateResponse::HasMorePages { state } = continuation else {
            panic!("missing continuation");
        };
        assert_eq!(state.as_bytes_slice().unwrap().as_ref(), &[token]);
        let reply = exchange(
            &mut peer,
            query(index, state),
            (7, 0, &request(index, Some(token))),
            Some((8, 0, &rows(value + 1, None))),
        )
        .await
        .unwrap();
        let final_page = reply
            .into_non_error_query_response()
            .unwrap()
            .into_query_result(())
            .unwrap()
            .into_rows_result()
            .unwrap();
        assert_eq!(final_page.single_row::<(i32,)>().unwrap(), (value + 1,));
    }
}

#[tokio::test(start_paused = true)]
async fn batch_reprepare_checks_every_occurrence_of_a_prepared_id() {
    use crate::value::CqlValue;

    let (conn, mut peer) = connection().await;
    let query = Statement::new("INSERT INTO ks.t (v) VALUES (?)");
    let prepare = text(&query.contents);
    let current = exchange(
        &mut peer,
        conn.prepare(&query),
        (9, 0, &prepare),
        Some((8, 0, &prepared(11))),
    )
    .await
    .unwrap();

    // Separate handles can span a schema change. Float and int occupy
    // the same number of bytes but interpret those bytes differently.
    let float_spec = b"\0\x02ks\0\x01t\0\x01v\0\x08";
    for (spec, second, bytes) in [
        (SPEC, CqlValue::Int(23), 23),
        (float_spec, CqlValue::Float(23.0), 23_f32.to_bits()),
    ] {
        let other = exchange(
            &mut peer,
            conn.prepare(&query),
            (9, 0, &prepare),
            Some((8, 0, &prepared_with_spec(11, spec))),
        )
        .await
        .unwrap();
        let mut batch = Batch::default();
        batch.append_statement(current.clone());
        batch.append_statement(other);
        let mut expected = vec![0, 0, 2];
        for value in [17, bytes] {
            expected.extend([1, 0, 1, 11, 0, 1]);
            expected.put_i32(4);
            expected.put_u32(value);
        }
        expected.extend([0, 1, 0]);
        let server = async {
            answer(&mut peer, (13, 0, &expected), Some((0, 0, UNPREPARED_11))).await;
            answer(&mut peer, (9, 0, &prepare), Some((8, 0, &prepared(11)))).await;
            let stream = read_request(&mut peer, (13, 0, &expected)).await;
            assert_eq!(spec, SPEC, "batch retried with incompatible bindings");
            respond(&mut peer, stream, 8, 0, VOID).await;
        };
        let client = conn.batch_with_consistency(
            &batch,
            ((17_i32,), (second,)),
            Consistency::One,
            None,
            batch::BatchRoutingHint::without_routing_statement(),
            Default::default(),
        );
        let outcome = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::pin!(client);
            tokio::select! {
                result = &mut client => result,
                () = server => client.await,
            }
        })
        .await
        .unwrap();
        if spec == SPEC {
            assert!(matches!(
                outcome.unwrap().response,
                Response::Result(result::Result::Void)
            ));
        } else {
            assert!(matches!(
                outcome,
                Err(RequestAttemptError::RepreparedMetadataChanged)
            ));
        }
    }
}
