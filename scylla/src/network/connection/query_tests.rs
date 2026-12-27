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
    let mut data = vec![0, 0, 0, 4, 0, 1, id];
    data.put_i32(1); // global table
    data.put_i32(1); // bind markers
    data.put_i32(0); // partition key indices
    data.extend(SPEC);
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
