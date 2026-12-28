//! Loopback peer for the Session executable. Run with the verifier’s linkage adapter.
use scylla::client::session_builder::SessionBuilder;
use scylla::errors::{DbError, ExecutionError, RequestAttemptError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

const CANCEL: &str = "SELECT * FROM ks.abandoned";
const SUCCESS: &str = "INSERT INTO ks.t(k) VALUES (7)";
const ERROR: &str = "SELECT * FROM ks.failure";

async fn peer(mut conn: TcpStream, seen: mpsc::UnboundedSender<String>) {
    let mut header = [0_u8; 9];
    while conn.read_exact(&mut header).await.is_ok() {
        assert_eq!(&header[..2], &[4, 0]);
        let size = u32::from_be_bytes(header[5..].try_into().unwrap()) as usize;
        assert!(size <= 65536);
        let mut body = vec![0; size];
        conn.read_exact(&mut body).await.unwrap();
        let mut reply = (0, &[0u8; 6][..]); // SERVER_ERROR for unknown metadata queries
        match header[4] {
            5 => reply = (6, &[0, 0]),  // OPTIONS -> SUPPORTED
            1 | 11 => reply = (2, &[]), // STARTUP or REGISTER -> READY
            7 => {
                let n = u32::from_be_bytes(body[..4].try_into().unwrap()) as usize;
                let query = std::str::from_utf8(&body[4..4 + n]).unwrap();
                if matches!(query, CANCEL | SUCCESS | ERROR) {
                    seen.send(query.to_string()).unwrap();
                }
                if query == CANCEL {
                    continue;
                }
                if query == SUCCESS {
                    reply = (8, &[0, 0, 0, 1]); // RESULT VOID
                }
            }
            9 => {} // PREPARE
            _ => panic!("unexpected opcode"),
        }
        header[0] = 0x84;
        header[4] = reply.0;
        header[5..].copy_from_slice(&(reply.1.len() as u32).to_be_bytes());
        conn.write_all(&header).await.unwrap();
        conn.write_all(reply.1).await.unwrap();
    }
}

async fn exercise() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut log) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (conn, _) = listener.accept().await.unwrap();
            tokio::spawn(peer(conn, tx.clone()));
        }
    });
    let session = SessionBuilder::new()
        .known_node_addr(addr)
        .build()
        .await
        .unwrap();
    let mut pending = Box::pin(session.query_unpaged(CANCEL, ()));
    tokio::select! {
        query = log.recv() => assert_eq!(query.as_deref(), Some(CANCEL)),
        _ = &mut pending => panic!("unexpected completion"),
    }
    drop(pending);
    println!("cancelled after dispatch");
    let result = session.query_unpaged(SUCCESS, ()).await.unwrap();
    assert_eq!(log.recv().await.as_deref(), Some(SUCCESS));
    result.result_not_rows().unwrap();
    println!("success VOID");
    assert!(matches!(
        session.query_unpaged(ERROR, ()).await,
        Err(ExecutionError::LastAttemptError(
            RequestAttemptError::DbError(DbError::ServerError, _)
        ))
    ));
    assert_eq!(log.recv().await.as_deref(), Some(ERROR));
    session.shutdown().await;
    assert!(session.is_shutdown() && log.is_empty());
    println!("error SERVER_ERROR");
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(20), exercise())
            .await
            .unwrap()
    });
}
