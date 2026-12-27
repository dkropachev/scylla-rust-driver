//! Local peers exercise the production TCP, router and provider paths. All
//! tokens and certificates are synthetic. No database or outside service.
use super::*;
use crate::authentication::{AuthError, AuthenticatorSession};
use crate::cluster::node::ResolvedContactPoint;
use crate::frame::request::RequestOpcode as Request;
use crate::test_utils::CapturedLogs;
use async_trait::async_trait;
use std::sync::Mutex;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(10);
const MARKER: &str = "fixture-token";

async fn listener() -> (TcpListener, UntranslatedEndpoint) {
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let address = socket.local_addr().unwrap();
    (
        socket,
        UntranslatedEndpoint::ContactPoint(ResolvedContactPoint { address }),
    )
}

async fn request(socket: &mut (impl AsyncRead + Unpin), opcode: Request) -> (i16, Vec<u8>) {
    assert_eq!(socket.read_u16().await.unwrap(), 0x0400);
    let id = socket.read_i16().await.unwrap();
    assert!(id >= 0);
    assert_eq!(socket.read_u8().await.unwrap(), opcode as u8);
    let mut body = vec![0; socket.read_u32().await.unwrap() as usize];
    socket.read_exact(&mut body).await.unwrap();
    (id, body)
}

async fn reply(
    socket: &mut (impl AsyncWrite + Unpin),
    id: i16,
    opcode: ResponseOpcode,
    body: &[u8],
) {
    let mut frame = vec![0x84, 0];
    frame.extend(id.to_be_bytes());
    frame.push(opcode as u8);
    if opcode == ResponseOpcode::Error {
        frame[1] = scylla_cql::frame::flag::WARNING;
        frame.extend(
            u32::try_from(4 + MARKER.len() + body.len())
                .unwrap()
                .to_be_bytes(),
        );
        frame.extend(b"\0\x01\0\x0d");
        frame.extend(MARKER.as_bytes());
    } else {
        frame.extend(u32::try_from(body.len()).unwrap().to_be_bytes());
    }
    frame.extend(body);
    socket.write_all(&frame).await.unwrap();
    socket.flush().await.unwrap();
}

async fn quiescent(config: &HostConnectionConfig) {
    // Do not call stop_all here. It would hide a leaked task.
    timeout(LIMIT, async {
        while config.background_tasks.len() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a router survived its owner");
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Options,
    Startup,
    Start,
    Initial,
    Challenge,
    Response,
    Finish,
    Register,
}

#[derive(Default, Clone)]
struct Provider {
    reject: Option<Stage>,
    block: Option<Stage>,
    calls: Arc<Mutex<Vec<Stage>>>,
    entered: Arc<Notify>,
}

impl Provider {
    async fn check(&self, stage: Stage) -> Result<(), AuthError> {
        self.calls.lock().unwrap().push(stage);
        if self.block == Some(stage) {
            self.entered.notify_one();
            std::future::pending::<()>().await;
        }
        if self.reject == Some(stage) {
            return Err(MARKER.into());
        }
        Ok(())
    }
}

#[async_trait]
impl AuthenticatorProvider for Provider {
    async fn start_authentication_session(
        &self,
        name: &str,
    ) -> Result<(Option<Vec<u8>>, Box<dyn AuthenticatorSession>), AuthError> {
        assert_eq!(name, "test");
        self.check(Stage::Start).await?;
        Ok((Some(MARKER.as_bytes().to_vec()), Box::new(self.clone())))
    }
}

#[async_trait]
impl AuthenticatorSession for Provider {
    async fn evaluate_challenge(
        &mut self,
        token: Option<&[u8]>,
    ) -> Result<Option<Vec<u8>>, AuthError> {
        self.check(Stage::Challenge).await?;
        Ok(token.map(|b| b.to_vec()))
    }

    async fn success(&mut self, token: Option<&[u8]>) -> Result<(), AuthError> {
        assert_eq!(token, Some(&b"end"[..]));
        self.check(Stage::Finish).await
    }
}

// Drive the exchange to a requested pending wire read or callback. Leave
// the stream open there so that only the test can cause EOF or cancellation.
async fn until(
    socket: &mut (impl AsyncRead + AsyncWrite + Unpin),
    stage: Stage,
    rounds: u8,
) -> i16 {
    let (id, _) = request(socket, Request::Options).await;
    if stage == Stage::Options {
        return id;
    }
    reply(socket, id, ResponseOpcode::Supported, &[0, 0]).await;
    let (id, body) = request(socket, Request::Startup).await;
    let startup = scylla_cql::frame::types::read_string_map(&mut &*body).unwrap();
    assert_eq!(
        startup["CQL_VERSION"],
        options::DEFAULT_CQL_PROTOCOL_VERSION
    );
    if stage == Stage::Startup {
        return id;
    }
    reply(socket, id, ResponseOpcode::Authenticate, b"\0\x04test").await;
    if stage == Stage::Start {
        return id;
    }
    let (mut id, body) = request(socket, Request::AuthResponse).await;
    assert_eq!(body, b"\0\0\0\x0dfixture-token");
    if stage == Stage::Initial {
        return id;
    }
    for i in 0..rounds {
        let challenge = [0, 0, 0, 1, i];
        reply(socket, id, ResponseOpcode::AuthChallenge, &challenge).await;
        if stage == Stage::Challenge {
            return id;
        }
        let (next, body) = request(socket, Request::AuthResponse).await;
        assert_eq!(body, challenge);
        id = next;
        if stage == Stage::Response {
            return id;
        }
    }
    reply(socket, id, ResponseOpcode::AuthSuccess, b"\0\0\0\x03end").await;
    if stage == Stage::Finish {
        return id;
    }
    request(socket, Request::Register).await.0
}

fn control(provider: Option<Provider>) -> HostConnectionConfig {
    HostConnectionConfig {
        authenticator: provider.map(|p| Arc::new(p) as _),
        event_sender: Some((mpsc::channel(1).0, vec![EventType::StatusChange])),
        tls_config: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn plain_zero_and_multiple_challenges_then_register() {
    for rounds in [0, 3] {
        let (server, endpoint) = listener().await;
        let provider = Provider::default();
        let config = control(Some(provider.clone()));
        let script = async {
            let (mut peer, _) = server.accept().await.unwrap();
            let id = until(&mut peer, Stage::Register, rounds).await;
            reply(&mut peer, id, ResponseOpcode::Ready, &[]).await;
            peer
        };
        let (result, _peer) = timeout(LIMIT, async {
            tokio::join!(open_connection(&endpoint, None, &config), script)
        })
        .await
        .unwrap();
        let mut expected = vec![Stage::Start];
        expected.extend(std::iter::repeat_n(Stage::Challenge, rounds.into()));
        expected.push(Stage::Finish);
        assert_eq!(*provider.calls.lock().unwrap(), expected);
        let (conn, _errors) = result.unwrap();
        assert_eq!(config.background_tasks.len(), 1);
        drop(conn);
        quiescent(&config).await;
    }
}

#[tokio::test]
async fn eof_cancellation_and_caller_timeout_at_each_cql_stage() {
    use Stage::*;
    for stage in [
        Options, Startup, Start, Initial, Challenge, Response, Finish, Register,
    ] {
        for interruption in ["eof", "cancel", "timeout"] {
            let (server, endpoint) = listener().await;
            let provider = Provider {
                block: Some(stage),
                ..Default::default()
            };
            let config = control(Some(provider.clone()));
            let mut open = Box::pin(open_connection(&endpoint, None, &config));
            let mut peer = timeout(LIMIT, async {
                tokio::select! {
                    _ = &mut open => panic!("completed before {stage:?}"),
                    peer = async {
                        let (mut peer, _) = server.accept().await.unwrap();
                        until(&mut peer, stage, 1).await;
                        if matches!(stage, Start | Challenge | Finish) {
                            provider.entered.notified().await;
                        }
                        peer
                    } => peer,
                }
            })
            .await
            .unwrap();
            assert_eq!(config.background_tasks.len(), 1);
            match interruption {
                "eof" => {
                    peer.shutdown().await.unwrap();
                    let result = timeout(LIMIT, open).await.unwrap();
                    assert!(matches!(
                        result,
                        Err(ConnectionError::BrokenConnection(_)
                            | ConnectionError::ConnectionSetupRequestError(
                                ConnectionSetupRequestError {
                                    error: ConnectionSetupRequestErrorKind::BrokenConnection(_),
                                    ..
                                }
                            ))
                    ));
                }
                "timeout" => assert!(timeout(Duration::ZERO, open).await.is_err()),
                _ => drop(open),
            }
            quiescent(&config).await;
            assert_eq!(
                timeout(LIMIT, peer.read_u8())
                    .await
                    .unwrap()
                    .unwrap_err()
                    .kind(),
                std::io::ErrorKind::UnexpectedEof
            );
            assert_eq!(
                Arc::strong_count(&provider.calls),
                2,
                "retained callback at {stage:?}"
            );
        }
    }
}

#[tokio::test]
async fn reject_missing_or_failed_provider_premature_ready_and_echoed_diagnostics() {
    use ConnectionSetupRequestErrorKind as Kind;
    use Stage::*;
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_writer(logs.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    tracing::warn!("capture enabled");
    for (stage, missing) in [
        (Start, true),
        (Start, false),
        (Challenge, false),
        (Finish, false),
        (Initial, false),
        (Response, false),
        (Register, false),
    ] {
        let (server, endpoint) = listener().await;
        let config = control((!missing).then(|| Provider {
            reject: Some(stage),
            ..Default::default()
        }));
        let script = async {
            let (mut peer, _) = server.accept().await.unwrap();
            let id = until(&mut peer, stage, 1).await;
            match stage {
                Initial => reply(&mut peer, id, ResponseOpcode::Ready, &[]).await,
                Response => {
                    reply(
                        &mut peer,
                        id,
                        ResponseOpcode::Error,
                        b"\0\0\x01\0\0\x0dfixture-token",
                    )
                    .await
                }
                Register => {
                    reply(
                        &mut peer,
                        id,
                        ResponseOpcode::Error,
                        b"\0\0\x24\0\0\x0dfixture-token\0\x0dfixture-token\0\0",
                    )
                    .await
                }
                _ => (),
            }
            peer
        };
        let (result, _peer) = timeout(LIMIT, async {
            tokio::join!(open_connection(&endpoint, None, &config), script)
        })
        .await
        .unwrap();
        let Err(ConnectionError::ConnectionSetupRequestError(error)) = result else {
            panic!("missing setup error at {stage:?}");
        };
        assert!(!format!("{error} {error:?}").contains(MARKER));
        match (stage, missing, &error.error) {
            (Start, true, Kind::MissingAuthentication)
            | (Start, false, Kind::StartAuthSessionError(_))
            | (Challenge, _, Kind::AuthChallengeEvaluationError(_))
            | (Finish, _, Kind::AuthFinishError(_))
            | (Initial, _, Kind::UnexpectedResponse(_))
            | (Response, _, Kind::DbError(DbError::AuthenticationError, _))
            | (Register, _, Kind::DbError(DbError::Other(0x2400), _)) => (),
            _ => panic!("wrong failure at {stage:?}"),
        }
        quiescent(&config).await;
    }
    assert!(logs.text().contains("capture enabled"));
    assert!(!logs.text().contains(MARKER));
}

#[tokio::test]
async fn translation_failure_and_cancel_before_tcp() {
    struct Translator(bool);
    #[async_trait]
    impl AddressTranslator for Translator {
        async fn translate_address(
            &self,
            peer: &UntranslatedPeer,
        ) -> Result<SocketAddr, TranslationError> {
            if self.0 {
                std::future::pending::<()>().await;
            }
            Err(TranslationError::NoRuleForAddress(
                peer.untranslated_address(),
            ))
        }
    }

    let endpoint = UntranslatedEndpoint::Peer(PeerEndpoint {
        address: NodeAddr::Translatable("127.0.0.1:0".parse().unwrap()),
        host_id: Uuid::nil(),
        datacenter: None,
        rack: None,
    });
    for stall in [false, true] {
        let config = HostConnectionConfig {
            address_translator: Some(Arc::new(Translator(stall))),
            ..Default::default()
        };
        let open = open_connection(&endpoint, None, &config);
        if stall {
            assert!(timeout(Duration::ZERO, open).await.is_err());
        } else {
            assert!(matches!(
                open.await,
                Err(ConnectionError::TranslationError(_))
            ));
        }
        assert_eq!(config.background_tasks.len(), 0);
    }
    // The listening socket already owns this local TCP port.
    let (server, endpoint) = listener().await;
    let config = HostConnectionConfig::default();
    let result = open_connection(
        &endpoint,
        Some(server.local_addr().unwrap().port()),
        &config,
    )
    .await;
    assert!(matches!(result, Err(ConnectionError::IoError(_))));
    assert_eq!(config.background_tasks.len(), 0);
}

#[cfg(any(feature = "openssl-010", feature = "rustls-023"))]
mod tls {
    use super::*;
    use crate::client::session::TlsContext;

    enum Acceptor {
        #[cfg(feature = "openssl-010")]
        OpenSsl(openssl::ssl::SslContext),
        #[cfg(feature = "rustls-023")]
        Rustls(tokio_rustls::TlsAcceptor),
    }

    async fn established(mut peer: impl AsyncRead + AsyncWrite + Unpin) {
        let id = until(&mut peer, Stage::Startup, 0).await;
        reply(&mut peer, id, ResponseOpcode::Ready, &[]).await;
        // Hold the stream until the driver drops its connection.
        let mut byte = [0];
        assert!(!matches!(peer.read(&mut byte).await, Ok(1)));
    }

    impl Acceptor {
        async fn serve(self, socket: TcpStream) -> bool {
            match self {
                #[cfg(feature = "openssl-010")]
                Self::OpenSsl(context) => {
                    let ssl = openssl::ssl::Ssl::new(&context).unwrap();
                    let mut stream = tokio_openssl::SslStream::new(ssl, socket).unwrap();
                    if std::pin::Pin::new(&mut stream).accept().await.is_err() {
                        return false;
                    }
                    established(stream).await;
                }
                #[cfg(feature = "rustls-023")]
                Self::Rustls(acceptor) => {
                    let Ok(stream) = acceptor.accept(socket).await else {
                        return false;
                    };
                    established(stream).await;
                }
            }
            true
        }
    }

    // Each peer is trusted explicitly. Only its subject alternative IP
    // changes between the positive and negative identity tests.
    fn contexts(ip: &str) -> Vec<(TlsContext, Acceptor)> {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec![ip.to_string()]).unwrap();
        let mut pairs = Vec::new();
        #[cfg(feature = "openssl-010")]
        {
            use openssl::ssl::{SslConnector, SslContext, SslMethod};
            use openssl::{pkey::PKey, x509::X509};
            let cert = X509::from_der(cert.der()).unwrap();
            let mut server = SslContext::builder(SslMethod::tls_server()).unwrap();
            server.set_certificate(&cert).unwrap();
            server
                .set_private_key(&PKey::private_key_from_der(&signing_key.serialize_der()).unwrap())
                .unwrap();
            let server = server.build();
            for old in [false, true] {
                let mut builder = SslConnector::builder(SslMethod::tls_client()).unwrap();
                builder.cert_store_mut().add_cert(cert.clone()).unwrap();
                let client = if old {
                    #[expect(deprecated)]
                    TlsContext::OpenSsl010(builder.build().into_context())
                } else {
                    builder.into()
                };
                pairs.push((client, Acceptor::OpenSsl(server.clone())));
            }
        }
        #[cfg(feature = "rustls-023")]
        {
            use rustls::{
                ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer,
            };
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut roots = RootCertStore::empty();
            roots.add(cert.der().clone()).unwrap();
            let client = ClientConfig::builder_with_provider(provider.clone())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let server = ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert.der().clone()],
                    PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into(),
                )
                .unwrap();
            pairs.push((
                Arc::new(client).into(),
                Acceptor::Rustls(Arc::new(server).into()),
            ));
        }
        pairs
    }

    #[tokio::test]
    async fn provider_verifies_translated_ip_before_protocol() {
        for ip in ["127.0.0.1", "127.0.0.2"] {
            for (context, acceptor) in contexts(ip) {
                let (server, _) = listener().await;
                let remote = "127.0.0.2:9042".parse().unwrap();
                let endpoint = UntranslatedEndpoint::Peer(PeerEndpoint {
                    address: NodeAddr::Translatable(remote),
                    host_id: Uuid::nil(),
                    datacenter: None,
                    rack: None,
                });
                let mut translations = HashMap::new();
                translations.insert(remote, server.local_addr().unwrap());
                let config = ConnectionConfig {
                    tls_provider: Some(TlsProvider::new_with_global_context(context)),
                    address_translator: Some(Arc::new(translations)),
                    ..Default::default()
                }
                .to_host_connection_config(&endpoint, None, None, None);
                timeout(LIMIT, async {
                    let (accepted, ()) = tokio::join!(
                        async { acceptor.serve(server.accept().await.unwrap().0).await },
                        async {
                            let result = open_connection(&endpoint, None, &config).await;
                            if ip == "127.0.0.1" {
                                drop(result.unwrap());
                            } else {
                                assert!(matches!(result, Err(ConnectionError::IoError(_))));
                            }
                        }
                    );
                    assert_eq!(accepted, ip == "127.0.0.1");
                })
                .await
                .unwrap();
                quiescent(&config).await;
            }
        }
    }

    #[tokio::test]
    async fn stalled_handshake_cancels_or_reports_eof_without_a_router() {
        for (context, _) in contexts("127.0.0.1") {
            for end in ["cancel", "timeout", "eof"] {
                let (server, endpoint) = listener().await;
                let config = HostConnectionConfig {
                    tls_config: Some(TlsConfig::new_with_global_context(context.clone())),
                    ..Default::default()
                };
                timeout(LIMIT, async {
                    let mut open = Box::pin(open_connection(&endpoint, None, &config));
                    let mut peer = tokio::select! {
                        _ = &mut open => panic!("early setup result"),
                        peer = async {
                            let (mut peer, _) = server.accept().await.unwrap();
                            assert_eq!(peer.read_u8().await.unwrap(), 22);
                            peer
                        } => peer,
                    };
                    assert_eq!(config.background_tasks.len(), 0);
                    match end {
                        "cancel" => drop(open),
                        "timeout" => assert!(timeout(Duration::ZERO, open).await.is_err()),
                        _ => {
                            peer.shutdown().await.unwrap();
                            assert!(matches!(open.await, Err(ConnectionError::IoError(_))));
                        }
                    }
                    peer.read_to_end(&mut vec![]).await.unwrap();
                    assert_eq!(config.background_tasks.len(), 0);
                })
                .await
                .unwrap();
            }
        }
    }
}

#[tokio::test]
async fn cancel_tcp_before_reactor_reports_connect_completion() {
    let (server, endpoint) = listener().await;
    let config = HostConnectionConfig::default();
    let mut open = Box::pin(open_connection(&endpoint, None, &config));
    // A single-thread runtime cannot dispatch socket readiness before
    // control returns to the reactor. Do not yield until after cancellation.
    assert!(futures::poll!(&mut open).is_pending());
    assert_eq!(config.background_tasks.len(), 0);
    drop(open);
    let (mut socket, _) = timeout(LIMIT, server.accept()).await.unwrap().unwrap();
    assert_eq!(
        timeout(LIMIT, socket.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    assert_eq!(config.background_tasks.len(), 0);
}
