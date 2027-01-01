//! A scripted CQL v4 peer. Check the actual next frame after each poll,
//! without using wall-clock delays to assert that a request is blocked.
use super::*;
use bytes::BufMut;
use futures::poll;
use tokio::io::{AsyncReadExt, DuplexStream};
use tokio::time::timeout;

const QUERY: u8 = 0x07;
const PREPARE: u8 = 0x09;
const TEXT: &str = "SELECT v FROM t";
const TIMEOUT: Duration = Duration::from_secs(5);

struct Peer(DuplexStream);

impl Peer {
    async fn connect() -> (Connection, Self) {
        let (stream, peer) = tokio::io::duplex(4096);
        let (connection, _) = Connection::new_with_transport(
            stream,
            "127.0.0.1:9042".parse().unwrap(),
            HostConnectionConfig {
                write_coalescing_delay: None,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
        (connection, Self(peer))
    }

    async fn next(&mut self, opcode: u8, text: &str) -> i16 {
        let mut header = [0; 9];
        self.0.read_exact(&mut header).await.unwrap();
        assert_eq!(&header[..2], &[4, 0]);
        assert_eq!(header[4], opcode);
        let mut body = vec![0; u32::from_be_bytes(header[5..].try_into().unwrap()) as usize];
        self.0.read_exact(&mut body).await.unwrap();
        let mut body = &body[..];
        assert_eq!(frame::types::read_long_string(&mut body).unwrap(), text);
        if opcode == QUERY {
            assert_eq!(body, &[0, 6, 0]); // LOCAL_QUORUM and no flags.
        } else {
            assert!(body.is_empty());
        }
        i16::from_be_bytes([header[2], header[3]])
    }

    async fn reply(&mut self, stream: i16, result: i32, payload: &[u8]) {
        let mut frame = vec![0x84, 0];
        frame.put_i16(stream);
        frame.push(0x08); // RESULT
        frame.put_u32(4 + payload.len() as u32);
        frame.put_i32(result);
        frame.extend_from_slice(payload);
        self.0.write_all(&frame).await.unwrap();
    }

    async fn prepared(&mut self, stream: i16, id: u8) {
        let mut body = [0; 23]; // short bytes, empty prepared and result metadata
        body[1] = 1;
        body[2] = id;
        self.reply(stream, 4, &body).await;
    }

    async fn switched(&mut self) {
        let id = self.next(QUERY, "USE ks").await;
        self.reply(id, 3, b"\0\x02ks").await;
    }

    // This QUERY must pass any blocked prepare/switch, and would follow
    // a wrongly submitted one in the writer's FIFO.
    async fn ordinary(&mut self, conn: &Connection) {
        let query = Statement::new("SELECT now() FROM system.local");
        let (result, ()) = tokio::join!(conn.query_unpaged(&query), async {
            let id = self.next(QUERY, &query.contents).await;
            self.reply(id, 1, &[]).await;
        });
        result.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn switch_waits_for_all_replies_but_not_for_prepare_callers() {
    timeout(TIMEOUT, async {
        let (conn, mut peer) = Peer::connect().await;
        let statement = Statement::new(TEXT);
        let ks = VerifiedKeyspaceName::new("ks".into(), false).unwrap();
        let mut stalled = Box::pin(conn.prepare(&statement));
        let mut cancelled = Box::pin(conn.prepare_raw(&statement));
        assert!(poll!(&mut stalled).is_pending());
        assert!(poll!(&mut cancelled).is_pending());
        let first = peer.next(PREPARE, TEXT).await;
        let second = peer.next(PREPARE, TEXT).await;
        drop(cancelled);

        let mut switch = Box::pin(conn.use_keyspace(&ks));
        let mut later = Box::pin(conn.prepare(&statement));
        assert!(poll!(&mut switch).is_pending());
        assert!(poll!(&mut later).is_pending()); // cannot bypass the queued writer
        peer.ordinary(&conn).await;
        peer.prepared(first, 1).await;
        peer.ordinary(&conn).await;
        assert!(poll!(&mut switch).is_pending());
        peer.ordinary(&conn).await;
        peer.prepared(second, 1).await;
        let (result, ()) = tokio::join!(switch, peer.switched());
        result.unwrap();

        let (result, ()) = tokio::join!(later, async {
            let id = peer.next(PREPARE, TEXT).await;
            peer.prepared(id, 2).await;
        });
        assert_eq!(result.unwrap().get_id().as_ref(), &[2]);
        assert_eq!(stalled.await.unwrap().get_id().as_ref(), &[1]);
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_use_still_excludes_reprepare_until_its_reply() {
    timeout(TIMEOUT, async {
        let (conn, mut peer) = Peer::connect().await;
        let statement = Statement::new(TEXT);
        let (prepared, ()) = tokio::join!(conn.prepare(&statement), async {
            let id = peer.next(PREPARE, TEXT).await;
            peer.prepared(id, 1).await;
        });
        let prepared = prepared.unwrap();
        let ks = VerifiedKeyspaceName::new("Ks".into(), true).unwrap();
        let (result, switch) = tokio::join!(
            timeout(Duration::from_secs(1), conn.use_keyspace(&ks)),
            peer.next(QUERY, "USE \"Ks\"")
        );
        assert!(result.is_err());

        let mut recovery = Box::pin(conn.reprepare(&prepared, std::iter::empty()));
        assert!(poll!(&mut recovery).is_pending());
        peer.ordinary(&conn).await;
        peer.reply(switch, 3, b"\0\x02Ks").await;
        let (result, ()) = tokio::join!(recovery, async {
            let id = peer.next(PREPARE, TEXT).await;
            peer.prepared(id, 2).await;
        });
        assert!(matches!(
            result,
            Err(RequestAttemptError::RepreparedIdChanged { .. })
        ));
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancelling_before_submission_returns_access_and_writer_capacity() {
    timeout(TIMEOUT, async {
        let (conn, mut peer) = Peer::connect().await;
        let statement = Statement::new(TEXT);
        let ks = VerifiedKeyspaceName::new("ks".into(), false).unwrap();
        let queue = &conn.router_handle.submit_channel;
        let all = queue.reserve_many(queue.max_capacity()).await.unwrap();
        let mut waiting_for_writer = Box::pin(conn.prepare(&statement));
        let mut waiting_for_access = Box::pin(conn.use_keyspace(&ks));
        assert!(poll!(&mut waiting_for_writer).is_pending());
        assert!(poll!(&mut waiting_for_access).is_pending());
        drop(waiting_for_access);
        drop(waiting_for_writer);
        drop(all);
        let (result, ()) = tokio::join!(conn.use_keyspace(&ks), peer.switched());
        result.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn peer_failure_and_shutdown_wake_queued_and_submitted_requests() {
    timeout(TIMEOUT, async {
        for shutdown in [false, true] {
            let (conn, mut peer) = Peer::connect().await;
            let statement = Statement::new(TEXT);
            let ks = VerifiedKeyspaceName::new("ks".into(), false).unwrap();
            let mut switch = Box::pin(conn.use_keyspace(&ks));
            let mut prepare = Box::pin(conn.prepare(&statement));
            assert!(poll!(&mut switch).is_pending());
            peer.next(QUERY, "USE ks").await;
            assert!(poll!(&mut prepare).is_pending());
            if shutdown {
                conn.config.background_tasks.stop_all().await;
            } else {
                drop(peer);
            }
            assert!(matches!(
                prepare.await,
                Err(RequestAttemptError::BrokenConnectionError(_))
            ));
            assert!(matches!(
                switch.await,
                Err(UseKeyspaceError::RequestError(
                    RequestAttemptError::BrokenConnectionError(_)
                ))
            ));
            assert!(matches!(
                conn.prepare(&statement).await,
                Err(RequestAttemptError::BrokenConnectionError(_))
            ));
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn only_the_affected_connection_waits_for_the_use_reply() {
    timeout(TIMEOUT, async {
        let (conn, mut peer) = Peer::connect().await;
        let (other, mut other_peer) = Peer::connect().await;
        let statement = Statement::new(TEXT);
        let ks = VerifiedKeyspaceName::new("ks".into(), false).unwrap();
        let mut switch = Box::pin(conn.use_keyspace(&ks));
        let mut prepare = Box::pin(conn.prepare(&statement));
        assert!(poll!(&mut switch).is_pending());
        let id = peer.next(QUERY, "USE ks").await;
        assert!(poll!(&mut prepare).is_pending());
        peer.ordinary(&conn).await;
        let (result, ()) = tokio::join!(other.prepare(&statement), async {
            let id = other_peer.next(PREPARE, TEXT).await;
            other_peer.prepared(id, 1).await;
        });
        result.unwrap();

        peer.reply(id, 3, b"\0\x02ks").await;
        let (result, ()) = tokio::join!(prepare, async {
            let id = peer.next(PREPARE, TEXT).await;
            peer.prepared(id, 2).await;
        });
        result.unwrap();
        switch.await.unwrap();
    })
    .await
    .unwrap();
}
