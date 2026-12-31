//! End-to-end tests for TLS (`rediss://`) and mutual TLS (mTLS) support.

use bytes::{Buf, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Listeners, Options};
use cachyon::store::Store;
use cachyon::tls::{self, ClientAuth, TlsConfig};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose,
    IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::io::{BufRead, BufReader, Read};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_rustls::{client::TlsStream, TlsConnector};

// ----------------------------------------------------------------- PKI helpers

struct PkiBundle {
    ca_pem: String,
    server_cert_pem: String,
    server_key_pem: String,
    client_cert_pem: String,
    client_key_pem: String,
    untrusted_client_cert_pem: String,
    untrusted_client_key_pem: String,
}

fn generate_ca(cn: &str) -> (Certificate, Issuer<'static, KeyPair>) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    let cert = params.self_signed(&key).unwrap();
    let issuer = Issuer::new(params, key);
    (cert, issuer)
}

fn issue_leaf(issuer: &Issuer<'_, KeyPair>, cn: &str, server: bool) -> (Certificate, KeyPair) {
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::NoCa;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    if server {
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.subject_alt_names = vec![
            SanType::DnsName("localhost".try_into().unwrap()),
            SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        ];
    } else {
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    }
    let cert = params.signed_by(&key, issuer).unwrap();
    (cert, key)
}

fn generate_pki() -> PkiBundle {
    let (ca_cert, ca_issuer) = generate_ca("Cachyon Test CA");
    let (server_cert, server_key) = issue_leaf(&ca_issuer, "localhost", true);
    let (client_cert, client_key) = issue_leaf(&ca_issuer, "cachyon-client", false);

    let (_other_ca_cert, other_issuer) = generate_ca("Untrusted Test CA");
    let (untrusted_cert, untrusted_key) = issue_leaf(&other_issuer, "untrusted-client", false);

    PkiBundle {
        ca_pem: ca_cert.pem(),
        server_cert_pem: server_cert.pem(),
        server_key_pem: server_key.serialize_pem(),
        client_cert_pem: client_cert.pem(),
        client_key_pem: client_key.serialize_pem(),
        untrusted_client_cert_pem: untrusted_cert.pem(),
        untrusted_client_key_pem: untrusted_key.serialize_pem(),
    }
}

fn make_client_config(
    ca_pem: &str,
    client_identity: Option<(&str, &str)>,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
        roots.add(cert.unwrap().into_owned()).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_root_certificates(roots);
    let config = match client_identity {
        None => builder.with_no_client_auth(),
        Some((cert_pem, key_pem)) => {
            let certs: Vec<CertificateDer<'static>> =
                CertificateDer::pem_slice_iter(cert_pem.as_bytes())
                    .map(|c| c.unwrap().into_owned())
                    .collect();
            let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes()).unwrap();
            builder.with_client_auth_cert(certs, key).unwrap()
        }
    };
    Arc::new(config)
}

// ----------------------------------------------------------------- RESP client

struct RespClient<S> {
    stream: S,
    buf: BytesMut,
}

impl RespClient<TcpStream> {
    async fn connect_plain(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.unwrap();
        Self { stream, buf: BytesMut::with_capacity(4096) }
    }
}

impl RespClient<TlsStream<TcpStream>> {
    async fn connect_tls(addr: SocketAddr, config: Arc<ClientConfig>) -> std::io::Result<Self> {
        let tcp = TcpStream::connect(addr).await?;
        let connector = TlsConnector::from(config);
        let server_name = ServerName::try_from("localhost").unwrap();
        let stream = connector.connect(server_name, tcp).await?;
        Ok(Self { stream, buf: BytesMut::with_capacity(4096) })
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> RespClient<S> {
    async fn send_args(&mut self, args: &[&[u8]]) -> std::io::Result<()> {
        let wire = Resp::bulk_array(args.iter().map(|a| a.to_vec())).to_bytes();
        self.stream.write_all(&wire).await?;
        self.stream.flush().await
    }

    async fn read_reply(&mut self) -> std::io::Result<Option<Resp>> {
        loop {
            match parse(&self.buf) {
                Ok((reply, used)) => {
                    self.buf.advance(used);
                    return Ok(Some(reply));
                }
                Err(ParseError::Incomplete) => {
                    let n = self.stream.read_buf(&mut self.buf).await?;
                    if n == 0 {
                        assert!(self.buf.is_empty(), "EOF mid-reply: {:?}", self.buf);
                        return Ok(None);
                    }
                }
                Err(ParseError::Invalid(reason)) => {
                    panic!("invalid RESP reply: {reason}");
                }
            }
        }
    }

    async fn cmd(&mut self, args: &[&[u8]]) -> std::io::Result<Option<Resp>> {
        self.send_args(args).await?;
        self.read_reply().await
    }
}

fn free_local_port() -> u16 {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let mut dir = std::env::temp_dir();
        let unique = format!(
            "cachyon-tls-{prefix}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        dir.push(unique);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// ----------------------------------------------------------------- Tests

#[tokio::test]
async fn tls_handshake_ping_set_get_pipeline_and_large_payload() {
    let pki = generate_pki();
    // Write PEM files to disk to exercise `TlsConfig` + `tls::build_acceptor`
    // (including a 2-cert chain: leaf + CA).
    let dir = TempDir::new("basic");
    let cert_path = dir.0.join("server-chain.pem");
    let key_path = dir.0.join("server.key");
    std::fs::write(&cert_path, format!("{}\n{}", pki.server_cert_pem, pki.ca_pem)).unwrap();
    std::fs::write(&key_path, &pki.server_key_pem).unwrap();

    let acceptor = tls::build_acceptor(&TlsConfig {
        cert_file: cert_path,
        key_file: key_path,
        ca_cert_file: None,
        client_auth: ClientAuth::No,
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop_tx, stop_rx) = oneshot::channel();
    let server_task = tokio::spawn(server::serve_until(
        Listeners::tls(listener, acceptor),
        engine,
        Options::default(),
        async {
            let _ = stop_rx.await;
        },
    ));

    // Test both TLS 1.3 and TLS 1.2 clients.
    for versions in [
        &[&rustls::version::TLS13][..],
        &[&rustls::version::TLS12][..],
    ] {
        let client_cfg = make_client_config(&pki.ca_pem, None, versions);
        let mut client = RespClient::connect_tls(tls_addr, client_cfg).await.unwrap();

        assert_eq!(client.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));
        assert_eq!(
            client.cmd(&[b"SET", b"greeting", b"hello-tls"]).await.unwrap(),
            Some(Resp::ok())
        );
        assert_eq!(
            client.cmd(&[b"GET", b"greeting"]).await.unwrap(),
            Some(Resp::bulk("hello-tls"))
        );

        // Large value (> FLUSH_AT = 64 KiB) to verify TLS record flushing.
        let big = vec![b'Z'; 128 * 1024];
        assert_eq!(
            client.cmd(&[b"SET", b"big", &big]).await.unwrap(),
            Some(Resp::ok())
        );
        assert_eq!(
            client.cmd(&[b"GET", b"big"]).await.unwrap(),
            Some(Resp::Bulk(big.into()))
        );

        // Pipelined batch of 40 commands.
        let mut batch = Vec::new();
        for i in 0..40 {
            let key = format!("pipe:{i}");
            let val = format!("val:{i}");
            batch.extend_from_slice(
                &Resp::bulk_array([b"SET".to_vec(), key.into_bytes(), val.into_bytes()]).to_bytes(),
            );
        }
        client.stream.write_all(&batch).await.unwrap();
        client.stream.flush().await.unwrap();
        for _ in 0..40 {
            assert_eq!(client.read_reply().await.unwrap(), Some(Resp::ok()));
        }

        assert_eq!(client.cmd(&[b"QUIT"]).await.unwrap(), Some(Resp::ok()));
        assert_eq!(client.read_reply().await.unwrap(), None);
    }

    let _ = stop_tx.send(());
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn plaintext_and_slowloris_clients_on_tls_port_do_not_stall_accept_loop() {
    let pki = generate_pki();
    let acceptor = tls::build_acceptor_from_pem(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
        None,
        ClientAuth::No,
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop_tx, stop_rx) = oneshot::channel();
    let options = Options {
        tls_handshake_timeout: Duration::from_millis(200),
        max_clients: 4,
        ..Options::default()
    };
    let server_task = tokio::spawn(server::serve_until(
        Listeners::tls(listener, acceptor),
        engine,
        options,
        async {
            let _ = stop_rx.await;
        },
    ));

    // 1. Plaintext client sends a RESP PING on the TLS port: server rejects it
    //    without crashing or stalling.
    let mut plain = TcpStream::connect(tls_addr).await.unwrap();
    plain.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut junk = [0u8; 256];
    let plain_closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match plain.read(&mut junk).await {
                Ok(0) | Err(_) => break,
                Ok(_) => {}
            }
        }
    })
    .await;
    assert!(plain_closed.is_ok(), "plaintext peer on TLS port was not closed");

    // 2. Slowloris client connects and sends nothing: must NOT block a
    //    concurrent legitimate TLS client, and must be timed out & closed.
    let mut slowloris = TcpStream::connect(tls_addr).await.unwrap();

    let client_cfg = make_client_config(&pki.ca_pem, None, rustls::DEFAULT_VERSIONS);
    let mut good = tokio::time::timeout(
        Duration::from_secs(2),
        RespClient::connect_tls(tls_addr, client_cfg),
    )
    .await
    .expect("TLS accept loop stalled by slowloris")
    .unwrap();
    assert_eq!(good.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));

    // Slowloris should be dropped once tls_handshake_timeout (200ms) elapses.
    let mut byte = [0u8; 1];
    let slow_closed = tokio::time::timeout(Duration::from_secs(2), slowloris.read(&mut byte))
        .await
        .expect("slowloris connection was not timed out");
    assert!(matches!(slow_closed, Ok(0) | Err(_)));

    let _ = stop_tx.send(());
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn dual_plaintext_and_tls_ports_share_keyspace_pubsub_clients_and_limits() {
    let pki = generate_pki();
    let acceptor = tls::build_acceptor_from_pem(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
        None,
        ClientAuth::No,
    )
    .unwrap();

    let tcp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tls_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();

    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop_tx, stop_rx) = oneshot::channel();
    let options = Options {
        max_clients: 2,
        shutdown_grace: Duration::from_secs(2),
        ..Options::default()
    };
    let server_task = tokio::spawn(server::serve_until(
        Listeners::both(tcp_listener, tls_listener, acceptor),
        engine,
        options,
        async {
            let _ = stop_rx.await;
        },
    ));

    let client_cfg = make_client_config(&pki.ca_pem, None, rustls::DEFAULT_VERSIONS);
    let mut plain = RespClient::connect_plain(tcp_addr).await;
    let mut tls_client = RespClient::connect_tls(tls_addr, Arc::clone(&client_cfg))
        .await
        .unwrap();

    // Shared keyspace in both directions.
    assert_eq!(plain.cmd(&[b"SET", b"k1", b"from-plain"]).await.unwrap(), Some(Resp::ok()));
    assert_eq!(
        tls_client.cmd(&[b"GET", b"k1"]).await.unwrap(),
        Some(Resp::bulk("from-plain"))
    );
    assert_eq!(tls_client.cmd(&[b"SET", b"k2", b"from-tls"]).await.unwrap(), Some(Resp::ok()));
    assert_eq!(
        plain.cmd(&[b"GET", b"k2"]).await.unwrap(),
        Some(Resp::bulk("from-tls"))
    );

    // Shared CLIENT LIST reports real peer/local addresses for both transports.
    let list_reply = tls_client.cmd(&[b"CLIENT", b"LIST"]).await.unwrap().unwrap();
    let Resp::Bulk(list_bytes) = list_reply else {
        panic!("expected bulk CLIENT LIST, got {list_reply:?}");
    };
    let list_str = String::from_utf8(list_bytes.to_vec()).unwrap();
    assert_eq!(list_str.matches("id=").count(), 2, "{list_str}");
    assert!(list_str.contains(&format!("laddr={tcp_addr}")), "{list_str}");
    assert!(list_str.contains(&format!("laddr={tls_addr}")), "{list_str}");

    // Shared max_clients budget: 2 slots are occupied, so a 3rd TLS client is refused.
    let mut third_tls = RespClient::connect_tls(tls_addr, Arc::clone(&client_cfg))
        .await
        .unwrap();
    assert_eq!(
        third_tls.read_reply().await.unwrap(),
        Some(Resp::error("ERR max number of clients reached"))
    );
    assert_eq!(third_tls.read_reply().await.unwrap(), None);

    // Shared pub/sub across transports: TLS subscribes, plaintext publishes.
    assert_eq!(
        tls_client.cmd(&[b"SUBSCRIBE", b"updates"]).await.unwrap(),
        Some(Resp::Array(vec![
            Resp::bulk("subscribe"),
            Resp::bulk("updates"),
            Resp::Integer(1),
        ]))
    );
    assert_eq!(
        plain.cmd(&[b"PUBLISH", b"updates", b"cross-transport"]).await.unwrap(),
        Some(Resp::Integer(1))
    );
    assert_eq!(
        tls_client.read_reply().await.unwrap(),
        Some(Resp::Array(vec![
            Resp::bulk("message"),
            Resp::bulk("updates"),
            Resp::bulk("cross-transport"),
        ]))
    );

    let _ = stop_tx.send(());
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn mtls_required_and_optional_client_certificate_verification() {
    let pki = generate_pki();

    // --- 1. ClientAuth::Yes (required mTLS) ---
    let acceptor = tls::build_acceptor_from_pem(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
        Some(pki.ca_pem.as_bytes()),
        ClientAuth::Yes,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop_tx, stop_rx) = oneshot::channel();
    let server_task = tokio::spawn(server::serve_until(
        Listeners::tls(listener, acceptor),
        engine,
        Options::default(),
        async {
            let _ = stop_rx.await;
        },
    ));

    // Valid client cert signed by server's CA -> accepted.
    let valid_cfg = make_client_config(
        &pki.ca_pem,
        Some((&pki.client_cert_pem, &pki.client_key_pem)),
        rustls::DEFAULT_VERSIONS,
    );
    let mut valid = RespClient::connect_tls(addr, valid_cfg).await.unwrap();
    assert_eq!(valid.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));

    // Missing client cert -> rejected (either during handshake or first read in TLS 1.3).
    let no_cert_cfg = make_client_config(&pki.ca_pem, None, rustls::DEFAULT_VERSIONS);
    let no_cert_rejected = match RespClient::connect_tls(addr, no_cert_cfg).await {
        Err(_) => true,
        Ok(mut client) => match client.cmd(&[b"PING"]).await {
            Err(_) | Ok(None) => true,
            Ok(Some(reply)) => panic!("expected rejection without client cert, got {reply:?}"),
        },
    };
    assert!(no_cert_rejected);

    // Untrusted client cert (signed by another CA) -> rejected.
    let untrusted_cfg = make_client_config(
        &pki.ca_pem,
        Some((&pki.untrusted_client_cert_pem, &pki.untrusted_client_key_pem)),
        rustls::DEFAULT_VERSIONS,
    );
    let untrusted_rejected = match RespClient::connect_tls(addr, untrusted_cfg).await {
        Err(_) => true,
        Ok(mut client) => match client.cmd(&[b"PING"]).await {
            Err(_) | Ok(None) => true,
            Ok(Some(reply)) => panic!("expected rejection with untrusted cert, got {reply:?}"),
        },
    };
    assert!(untrusted_rejected);

    let _ = stop_tx.send(());
    server_task.await.unwrap().unwrap();

    // --- 2. ClientAuth::Optional ---
    let opt_acceptor = tls::build_acceptor_from_pem(
        pki.server_cert_pem.as_bytes(),
        pki.server_key_pem.as_bytes(),
        Some(pki.ca_pem.as_bytes()),
        ClientAuth::Optional,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let opt_addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(4)));
    let (stop_tx, stop_rx) = oneshot::channel();
    let server_task = tokio::spawn(server::serve_until(
        Listeners::tls(listener, opt_acceptor),
        engine,
        Options::default(),
        async {
            let _ = stop_rx.await;
        },
    ));

    // Valid cert -> accepted.
    let valid_cfg = make_client_config(
        &pki.ca_pem,
        Some((&pki.client_cert_pem, &pki.client_key_pem)),
        rustls::DEFAULT_VERSIONS,
    );
    let mut c1 = RespClient::connect_tls(opt_addr, valid_cfg).await.unwrap();
    assert_eq!(c1.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));

    // No cert -> also accepted under optional mode.
    let no_cert_cfg = make_client_config(&pki.ca_pem, None, rustls::DEFAULT_VERSIONS);
    let mut c2 = RespClient::connect_tls(opt_addr, no_cert_cfg).await.unwrap();
    assert_eq!(c2.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));

    // Untrusted cert -> still rejected under optional mode!
    let untrusted_cfg = make_client_config(
        &pki.ca_pem,
        Some((&pki.untrusted_client_cert_pem, &pki.untrusted_client_key_pem)),
        rustls::DEFAULT_VERSIONS,
    );
    let untrusted_rejected = match RespClient::connect_tls(opt_addr, untrusted_cfg).await {
        Err(_) => true,
        Ok(mut client) => match client.cmd(&[b"PING"]).await {
            Err(_) | Ok(None) => true,
            Ok(Some(reply)) => {
                panic!("expected untrusted cert rejection in optional mode, got {reply:?}")
            }
        },
    };
    assert!(untrusted_rejected);

    let _ = stop_tx.send(());
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn cli_tls_only_mode_with_port_zero_and_mtls_flag_defaults() {
    let pki = generate_pki();
    let dir = TempDir::new("cli");
    let cert_path = dir.0.join("server.crt");
    let key_path = dir.0.join("server.key");
    let ca_path = dir.0.join("ca.crt");
    std::fs::write(&cert_path, &pki.server_cert_pem).unwrap();
    std::fs::write(&key_path, &pki.server_key_pem).unwrap();
    std::fs::write(&ca_path, &pki.ca_pem).unwrap();

    // CLI argument validation checks.
    for (args, expected) in [
        (
            vec!["--tls-port".into(), "6380".into()],
            "--tls-port requires --tls-cert-file",
        ),
        (
            vec![
                "--tls-port".into(),
                "6380".into(),
                "--tls-cert-file".into(),
                cert_path.to_string_lossy().into_owned(),
            ],
            "--tls-port requires --tls-key-file",
        ),
        (
            vec![
                "--tls-cert-file".into(),
                cert_path.to_string_lossy().into_owned(),
            ],
            "--tls-cert-file needs --tls-port",
        ),
        (
            vec![
                "--tls-port".into(),
                "6380".into(),
                "--tls-cert-file".into(),
                cert_path.to_string_lossy().into_owned(),
                "--tls-key-file".into(),
                key_path.to_string_lossy().into_owned(),
                "--tls-auth-clients".into(),
                "yes".into(),
            ],
            "--tls-auth-clients yes requires --tls-ca-cert-file",
        ),
        (
            vec![
                "--port".into(),
                "6380".into(),
                "--tls-port".into(),
                "6380".into(),
                "--tls-cert-file".into(),
                cert_path.to_string_lossy().into_owned(),
                "--tls-key-file".into(),
                key_path.to_string_lossy().into_owned(),
            ],
            "--port and --tls-port cannot both be 6380",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_cachyon"))
            .args(&args)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{args:?} unexpectedly succeeded");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(expected), "{args:?}: {stderr}");
    }

    // Spawn the real `cachyon` binary in TLS-only mode (`--port 0`) with
    // `--tls-ca-cert-file` (which defaults `--tls-auth-clients` to `yes`).
    let tls_port = free_local_port();
    let mut child = Command::new(env!("CARGO_BIN_EXE_cachyon"))
        .args([
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--tls-port",
            &tls_port.to_string(),
            "--tls-cert-file",
            cert_path.to_str().unwrap(),
            "--tls-key-file",
            key_path.to_str().unwrap(),
            "--tls-ca-cert-file",
            ca_path.to_str().unwrap(),
            "--shards",
            "2",
        ])
        .env("NO_COLOR", "1")
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let (tx, rx) = mpsc::channel();
    for stream in [
        Box::new(child.stdout.take().unwrap()) as Box<dyn Read + Send>,
        Box::new(child.stderr.take().unwrap()),
    ] {
        let tx = tx.clone();
        std::thread::spawn(move || {
            for line in BufReader::new(stream).lines() {
                let Ok(line) = line else { break };
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
    }

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut lines = Vec::new();
    let listening_line = loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(left) {
            Ok(line) => {
                let found = line.contains("cachyon listening");
                lines.push(line);
                if found {
                    break lines.last().unwrap().clone();
                }
            }
            Err(_) => {
                let _ = child.kill();
                panic!("server did not log 'cachyon listening'; logs: {lines:?}");
            }
        }
    };
    // Confirm TLS-only mode logged `tls_addr=` and did NOT open a plaintext `addr=`.
    assert!(
        listening_line.contains(&format!("tls_addr=127.0.0.1:{tls_port}")),
        "{listening_line}"
    );
    assert!(!listening_line.contains(" addr="), "{listening_line}");

    let addr: SocketAddr = format!("127.0.0.1:{tls_port}").parse().unwrap();

    // Because `--tls-ca-cert-file` was given without `--tls-auth-clients`,
    // mTLS defaults to `yes`: a client without a cert is rejected.
    let no_cert_cfg = make_client_config(&pki.ca_pem, None, rustls::DEFAULT_VERSIONS);
    let rejected = match RespClient::connect_tls(addr, no_cert_cfg).await {
        Err(_) => true,
        Ok(mut client) => matches!(client.cmd(&[b"PING"]).await, Err(_) | Ok(None)),
    };
    assert!(rejected, "expected mTLS default=yes to reject client without cert");

    // Client with valid CA-signed cert succeeds and can shut down cleanly.
    let valid_cfg = make_client_config(
        &pki.ca_pem,
        Some((&pki.client_cert_pem, &pki.client_key_pem)),
        rustls::DEFAULT_VERSIONS,
    );
    let mut client = RespClient::connect_tls(addr, valid_cfg).await.unwrap();
    assert_eq!(client.cmd(&[b"PING"]).await.unwrap(), Some(Resp::simple("PONG")));
    assert_eq!(
        client.cmd(&[b"SET", b"tls_only_key", b"works"]).await.unwrap(),
        Some(Resp::ok())
    );
    assert_eq!(
        client.cmd(&[b"GET", b"tls_only_key"]).await.unwrap(),
        Some(Resp::bulk("works"))
    );
    let _ = client.send_args(&[b"SHUTDOWN", b"NOSAVE"]).await;
    drop(client);

    let exit_deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= exit_deadline {
            let _ = child.kill();
            panic!("cachyon binary did not exit after SHUTDOWN NOSAVE");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(status.success(), "cachyon exited with {status}");
}
