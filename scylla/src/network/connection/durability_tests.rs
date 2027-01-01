//! The same successful CQL exchange permits different storage histories.
//! See contracts/limits/server-durability.md for the required server premises.

use super::*;
use crate::client::execution_profile::ExecutionProfile;
use crate::client::{RequestExecutionParams, RequestPaging};
use crate::observability::metrics::Metrics;
use bytes::BufMut;
use tokio::io::AsyncReadExt;

#[derive(Debug, PartialEq)]
struct Exchange {
    request: Vec<u8>,
    response: Vec<u8>,
}

// Use the production query, router and response paths on a fresh connection.
// The scripted peer independently checks the uncompressed CQL v4 QUERY.
async fn exchange(
    statement: Statement,
    default: Consistency,
    respond: impl FnOnce() -> Vec<u8>,
) -> (Exchange, QueryResult<()>) {
    let (transport, mut peer) = tokio::io::duplex(1024);
    let (conn, _errors) = Connection::new_with_transport(
        transport,
        "127.0.0.1:9042".parse().unwrap(),
        HostConnectionConfig::default(),
        None,
    )
    .await
    .unwrap();
    let profile = ExecutionProfile::builder()
        .consistency(default)
        .serial_consistency(None)
        .build();
    let metrics = Arc::new(Metrics::new().expect("valid histogram configuration"));
    let params = RequestExecutionParams::new_for_session_apis(
        &statement.config,
        &profile.0,
        &metrics,
        RequestPaging::Unpaged,
    );
    let query = conn.query_raw_with_consistency(
        &statement,
        params.consistency,
        params.serial_consistency,
        None,
        PagingState::start(),
    );
    let server = async {
        let mut request = vec![0; 9];
        peer.read_exact(&mut request).await.unwrap();
        assert_eq!(&request[..2], &[4, 0]);
        assert_eq!(request[4], 0x07); // QUERY
        let length = u32::from_be_bytes(request[5..9].try_into().unwrap()) as usize;
        assert_eq!(length, 4 + statement.contents.len() + 3);
        request.resize(9 + length, 0);
        peer.read_exact(&mut request[9..]).await.unwrap();
        let mut body = &request[9..];
        assert_eq!(
            frame::types::read_long_string(&mut body).unwrap(),
            statement.contents
        );
        assert_eq!(body, &[0, 4, 0]); // QUORUM, no query flags

        let result = respond();
        let mut response = vec![0x84, 0, request[2], request[3], 0x08]; // RESULT
        response.put_u32(result.len().try_into().unwrap());
        response.extend(result);
        peer.write_all(&response).await.unwrap();
        Exchange { request, response }
    };
    let (response, trace) = tokio::join!(query, server);
    let result = response
        .unwrap()
        .into_non_error_query_response()
        .unwrap()
        .into_query_result(())
        .unwrap();
    (trace, result)
}

fn row(value: i32) -> Vec<u8> {
    let mut body = Vec::new();
    body.put_i32(2); // ROWS
    body.put_i32(1); // global table spec
    body.put_i32(1); // column count
    body.extend_from_slice(b"\x00\x02ks\x00\x01t\x00\x01v");
    body.put_u16(9); // CQL int
    body.put_i32(1); // row count
    body.put_i32(4); // cell length
    body.put_i32(value);
    body
}

enum History {
    DurableQuorum,
    VolatileQuorum,
    OnlyOneReplica,
}

async fn history(scenario: History) -> (Exchange, i32) {
    let mut durable = [0; 3];
    let mut write = Statement::new("UPDATE ks.t SET v = 1 WHERE k = 7");
    write.set_consistency(Consistency::Quorum);
    let (ack, result) = exchange(write, Consistency::One, || {
        // A and B receive the update unless the coordinator counts only A.
        let live = match scenario {
            History::OnlyOneReplica => [1, 0, 0],
            _ => [1, 1, 0],
        };
        if !matches!(scenario, History::VolatileQuorum) {
            durable = live;
        }
        1_i32.to_be_bytes().to_vec() // VOID
    })
    .await;
    result.result_not_rows().unwrap();

    // Crash and restart. Only stable copies survive. B and C answer the read.
    // In this two-version history, 1 is the later version.
    let read = Statement::new("SELECT v FROM ks.t WHERE k = 7");
    let (_, result) = exchange(
        read,
        Consistency::Quorum,
        || row(durable[1].max(durable[2])),
    )
    .await;
    let (v,) = result
        .into_rows_result()
        .unwrap()
        .single_row::<(i32,)>()
        .unwrap();
    (ack, v)
}

#[tokio::test(start_paused = true)]
async fn identical_acknowledgements_do_not_certify_replication_or_persistence() {
    crate::test_utils::setup_tracing();
    tokio::time::timeout(Duration::from_secs(5), async {
        let (ack, recovered) = history(History::DurableQuorum).await;
        assert_eq!(recovered, 1);
        for scenario in [History::VolatileQuorum, History::OnlyOneReplica] {
            let (same_ack, stale) = history(scenario).await;
            assert_eq!(same_ack, ack);
            assert_eq!(stale, 0);
        }
    })
    .await
    .unwrap();
}
