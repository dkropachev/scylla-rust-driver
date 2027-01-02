//! Exercise setup failure without connecting to a cluster.
use std::process::Command;

#[test]
fn invalid_endpoint_is_not_a_clean_keyspace_scan() {
    let output = Command::new(env!("CARGO_BIN_EXE_find-stale-test-keyspaces"))
        .env("SCYLLA_URI", "127.0.0.1:invalid-port")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        "Connecting to 127.0.0.1:invalid-port ..."
    );
    assert!(String::from_utf8(output.stderr).unwrap().contains("Error:"));
}

#[tokio::test]
async fn rejected_event_registration_fails_the_scan() {
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut scan = tokio::process::Command::new(env!("CARGO_BIN_EXE_find-stale-test-keyspaces"));
    scan.env("SCYLLA_URI", address.to_string())
        .kill_on_drop(true);

    let peer = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        // Exercise the control connection through OPTIONS, STARTUP and
        // REGISTER. The last response is a CQL protocol error.
        for (request, response, body) in [
            (0x05, 0x06, b"\0\0".as_slice()),            // SUPPORTED
            (0x01, 0x02, b""),                           // READY
            (0x0b, 0x00, b"\0\0\0\x0a\0\x0apeer reply"), // ERROR
        ] {
            assert_eq!(socket.read_u16().await.unwrap(), 0x0400);
            let stream = socket.read_i16().await.unwrap();
            assert!(stream >= 0);
            assert_eq!(socket.read_u8().await.unwrap(), request);
            let len = socket.read_u32().await.unwrap();
            assert!(len < 65536);
            let mut payload = vec![0; len as usize];
            socket.read_exact(&mut payload).await.unwrap();

            let mut reply = vec![0x84, 0];
            reply.extend(stream.to_be_bytes());
            reply.push(response);
            reply.extend((body.len() as u32).to_be_bytes());
            reply.extend(body);
            socket.write_all(&reply).await.unwrap();
        }
        // Keep the connection open so EOF cannot hide the actual failure.
        socket
    };

    let (output, _socket) = timeout(Duration::from_secs(15), async {
        tokio::join!(scan.output(), peer)
    })
    .await
    .expect("session setup or process exit stalled");
    let output = output.unwrap();
    assert_eq!(output.status.code(), Some(1));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.trim(), format!("Connecting to {address} ..."));
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("Register"), "{stderr}");
    assert!(stderr.contains("ProtocolError"), "{stderr}");
    assert!(!stderr.contains("peer reply"), "{stderr}");
}
