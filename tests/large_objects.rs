//! End-to-end tests for zero-copy large-object (`SET`/`GET`/`MGET`/`GETEX`/
//! `GETDEL`/`SETEX`) vectored replies over plaintext TCP and TLS.

use bytes::{Buf, Bytes, BytesMut};
use cachyon::engine::Engine;
use cachyon::resp::{parse, ParseError, Resp};
use cachyon::server::{self, Listeners, Options};
use cachyon::store::Store;
use cachyon::tls::{self, ClientAuth, TlsConfig};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa,
    Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::{ClientConfig, RootCertStore};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, ServerName};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio_rustls::TlsConnector;

struct Client<S> {
    stream: S,
    buf: BytesMut,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    fn new(stream: S) -> Self {
        Self { stream, buf: BytesMut::with_capacity(64 * 1024) }
    }

    async fn send_raw(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
        self.stream.flush().await.unwrap();
    }

    async fn send_cmd(&mut self, args: &[&[u8]]) -> Resp {
        let wire = encode_cmd(args);
        self.send_raw(&wire).await;
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> Resp {
        loop {
            match parse(&self.buf) {
                Ok((resp, used)) => {
                    self.buf.advance(used);
                    return resp;
                }
                Err(ParseError::Incomplete) => {
                    if self.buf.capacity() - self.buf.len() < 64 * 1024 {
                        self.buf.reserve(64 * 1024);
                    }
                    let n = self.stream.read_buf(&mut self.buf).await.unwrap();
                    assert!(n > 0, "unexpected EOF while reading reply");
                }
                Err(ParseError::Invalid(reason)) => {
                    panic!("invalid RESP reply: {reason}");
                }
            }
        }
    }
}

fn encode_cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Deterministic binary pattern containing `\r\n`, `\0`, `$`, `*`, and
/// high bytes so any framing or slice-offset bug corrupts verification.
fn pattern(size: usize, seed: u8) -> Vec<u8> {
    let mut buf = vec![0u8; size];
    for (i, b) in buf.iter_mut().enumerate() {
        *b = match i % 7 {
            0 => b'\r',
            1 => b'\n',
            2 => 0,
            3 => b'$',
            4 => b'*',
            _ => ((i as u8).wrapping_mul(31)).wrapping_add(seed),
        };
    }
    buf
}

async fn start_tcp_server() -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(16)));
    let (tx, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = server::serve_until(
            Listeners::tcp(listener),
            engine,
            Options::default(),
            async {
                let _ = rx.await;
            },
        )
        .await;
    });
    (addr, tx, task)
}

#[tokio::test]
async fn roundtrip_sizes_across_inline_and_vectored_boundaries() {
    let (addr, stop, task) = start_tcp_server().await;
    let mut c = Client::new(TcpStream::connect(addr).await.unwrap());

    let sizes = [0, 64, 512, 513, 4095, 4096, 4097, 16 * 1024, 256 * 1024, 1024 * 1024, 4 * 1024 * 1024];
    for (idx, &size) in sizes.iter().enumerate() {
        let key = format!("blob:{size}");
        let val = pattern(size, idx as u8 + 1);
        assert_eq!(c.send_cmd(&[b"SET", key.as_bytes(), &val]).await, Resp::ok());
        assert_eq!(c.send_cmd(&[b"GET", key.as_bytes()]).await, Resp::Bulk(Bytes::from(val.clone())));

        // Overwrite existing large key and verify old value via SET ... GET
        let val2 = pattern(size, idx as u8 + 99);
        assert_eq!(
            c.send_cmd(&[b"SET", key.as_bytes(), &val2, b"GET"]).await,
            Resp::Bulk(Bytes::from(val))
        );
        assert_eq!(c.send_cmd(&[b"GET", key.as_bytes()]).await, Resp::Bulk(Bytes::from(val2)));
    }

    // SETEX, GETEX, GETDEL on 64 KiB payload
    let big = pattern(64 * 1024, 77);
    assert_eq!(c.send_cmd(&[b"SETEX", b"kv:ex", b"300", &big]).await, Resp::ok());
    assert_eq!(
        c.send_cmd(&[b"GETEX", b"kv:ex", b"EX", b"600"]).await,
        Resp::Bulk(Bytes::from(big.clone()))
    );
    assert_eq!(c.send_cmd(&[b"GETDEL", b"kv:ex"]).await, Resp::Bulk(Bytes::from(big)));
    assert_eq!(c.send_cmd(&[b"GET", b"kv:ex"]).await, Resp::Null);

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn pipelined_mixed_small_and_large_interleaved_and_mget() {
    let (addr, stop, task) = start_tcp_server().await;
    let mut c = Client::new(TcpStream::connect(addr).await.unwrap());

    // Store 30 large keys (> FLUSH_LARGE_CHUNKS = 24 and > FLUSH_LARGE_AT = 256 KiB)
    // plus small keys, and fetch them all in one interleaved pipeline burst.
    let mut expected_large = Vec::new();
    for i in 0..30usize {
        let key = format!("L:{i}");
        let val = pattern(16 * 1024 + i * 13, i as u8);
        assert_eq!(c.send_cmd(&[b"SET", key.as_bytes(), &val]).await, Resp::ok());
        expected_large.push((key, val));
    }
    assert_eq!(c.send_cmd(&[b"SET", b"S:small", b"tiny"]).await, Resp::ok());

    let mut pipeline = Vec::new();
    for (key, _) in &expected_large {
        pipeline.extend_from_slice(&encode_cmd(&[b"GET", b"S:small"]));
        pipeline.extend_from_slice(&encode_cmd(&[b"GET", key.as_bytes()]));
        pipeline.extend_from_slice(&encode_cmd(&[b"GET", b"missing"]));
    }
    // Also pipeline an MGET returning 30 large values + small + missing in one array!
    let mut mget_args: Vec<&[u8]> = vec![b"MGET"];
    for (key, _) in &expected_large {
        mget_args.push(key.as_bytes());
    }
    mget_args.push(b"S:small");
    mget_args.push(b"missing");
    pipeline.extend_from_slice(&encode_cmd(&mget_args));

    c.send_raw(&pipeline).await;

    for (_, val) in &expected_large {
        assert_eq!(c.read_reply().await, Resp::Bulk(Bytes::from_static(b"tiny")));
        assert_eq!(c.read_reply().await, Resp::Bulk(Bytes::from(val.clone())));
        assert_eq!(c.read_reply().await, Resp::Null);
    }
    let mget_reply = c.read_reply().await;
    match mget_reply {
        Resp::Array(items) => {
            assert_eq!(items.len(), expected_large.len() + 2);
            for (i, (_, val)) in expected_large.iter().enumerate() {
                assert_eq!(items[i], Resp::Bulk(Bytes::from(val.clone())));
            }
            assert_eq!(items[expected_large.len()], Resp::Bulk(Bytes::from_static(b"tiny")));
            assert_eq!(items[expected_large.len() + 1], Resp::Null);
        }
        other => panic!("expected array from MGET, got {other:?}"),
    }

    // Verify INFO stats total_net_output_bytes counts all vectored bytes.
    let Resp::Bulk(info) = c.send_cmd(&[b"INFO", b"stats"]).await else {
        panic!("expected bulk INFO stats");
    };
    let info_str = std::str::from_utf8(&info).unwrap();
    let net_out: u64 = info_str
        .lines()
        .find_map(|line| line.strip_prefix("total_net_output_bytes:"))
        .expect("missing total_net_output_bytes")
        .trim()
        .parse()
        .unwrap();
    // We fetched 30 * 16 KiB twice (GET pipeline + MGET) = ~980 KiB minimum.
    assert!(
        net_out >= 950_000,
        "expected total_net_output_bytes >= 950_000 (including vectored chunks), got {net_out}"
    );

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn resp3_and_allkeys_lru_large_objects() {
    let (addr, stop, task) = start_tcp_server().await;
    let mut c = Client::new(TcpStream::connect(addr).await.unwrap());

    assert_eq!(c.send_cmd(&[b"CONFIG", b"SET", b"maxmemory-policy", b"allkeys-lru"]).await, Resp::ok());
    let v1 = pattern(256 * 1024, 11);
    let v2 = pattern(256 * 1024, 22);
    let v3 = pattern(256 * 1024, 33);
    assert_eq!(c.send_cmd(&[b"SET", b"kv:1", &v1]).await, Resp::ok());
    assert_eq!(c.send_cmd(&[b"SET", b"kv:2", &v2]).await, Resp::ok());
    assert_eq!(c.send_cmd(&[b"CONFIG", b"SET", b"maxmemory", b"400000"]).await, Resp::ok());

    // Refresh kv:1 via zero-copy vectored GET so kv:2 is oldest.
    assert_eq!(c.send_cmd(&[b"GET", b"kv:1"]).await, Resp::Bulk(Bytes::from(v1.clone())));
    assert_eq!(c.send_cmd(&[b"SET", b"kv:3", &v3]).await, Resp::ok());
    assert_eq!(c.send_cmd(&[b"GET", b"kv:2"]).await, Resp::Null);
    assert_eq!(c.send_cmd(&[b"GET", b"kv:1"]).await, Resp::Bulk(Bytes::from(v1.clone())));
    assert_eq!(c.send_cmd(&[b"GET", b"kv:3"]).await, Resp::Bulk(Bytes::from(v3.clone())));

    // Switch to RESP3 and verify large bulk + RESP3 null (`_\r\n`).
    c.send_raw(&encode_cmd(&[b"HELLO", b"3"])).await;
    // Drain the RESP3 map reply (`%...`), then verify `GET kv:1` and `GET missing`.
    let mut tmp = vec![0u8; 4096];
    let n = c.stream.read(&mut tmp).await.unwrap();
    assert!(n > 0 && tmp[0] == b'%', "expected RESP3 map from HELLO 3");

    c.send_raw(&encode_cmd(&[b"GET", b"kv:1"])).await;
    assert_eq!(c.read_reply().await, Resp::Bulk(Bytes::from(v1)));

    c.send_raw(&encode_cmd(&[b"GET", b"missing"])).await;
    let mut null_buf = [0u8; 3];
    c.stream.read_exact(&mut null_buf).await.unwrap();
    assert_eq!(&null_buf, b"_\r\n");

    let _ = stop.send(());
    task.await.unwrap();
}

#[tokio::test]
async fn tls_large_object_roundtrip() {
    // Generate ephemeral self-signed CA + server cert in memory.
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(DnType::CommonName, "LargeObj Test CA");
    ca_params.distinguished_name = ca_dn;
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = Issuer::new(ca_params, ca_key);

    let srv_key = KeyPair::generate().unwrap();
    let mut srv_params = CertificateParams::default();
    srv_params.is_ca = IsCa::NoCa;
    srv_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    srv_params.subject_alt_names = vec![
        SanType::DnsName("localhost".try_into().unwrap()),
        SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    ];
    let srv_cert = srv_params.signed_by(&srv_key, &ca_issuer).unwrap();

    let dir = std::env::temp_dir().join(format!("cachyon-large-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cert_path = dir.join("srv.crt");
    let key_path = dir.join("srv.key");
    std::fs::write(&cert_path, srv_cert.pem()).unwrap();
    std::fs::write(&key_path, srv_key.serialize_pem()).unwrap();

    let acceptor = tls::build_acceptor(&TlsConfig {
        cert_file: cert_path.clone(),
        key_file: key_path.clone(),
        ca_cert_file: None,
        client_auth: ClientAuth::No,
    })
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let engine = Arc::new(Engine::new(Store::new(8)));
    let (stop, rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = server::serve_until(
            Listeners::tls(listener, acceptor),
            engine,
            Options::default(),
            async {
                let _ = rx.await;
            },
        )
        .await;
    });

    let mut roots = RootCertStore::empty();
    for der in CertificateDer::pem_slice_iter(ca_cert.pem().as_bytes()) {
        roots.add(der.unwrap().into_owned()).unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let client_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls_stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let mut c = Client::new(tls_stream);

    let payload = pattern(512 * 1024, 42);
    assert_eq!(c.send_cmd(&[b"SET", b"tls:big", &payload]).await, Resp::ok());
    assert_eq!(c.send_cmd(&[b"GET", b"tls:big"]).await, Resp::Bulk(Bytes::from(payload.clone())));
    assert_eq!(
        c.send_cmd(&[b"MGET", b"tls:big", b"missing"]).await,
        Resp::Array(vec![Resp::Bulk(Bytes::from(payload)), Resp::Null])
    );

    let _ = stop.send(());
    task.await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn concurrent_4mb_get_vectored_roundtrip() {
    let (addr, stop, task) = start_tcp_server().await;
    let payload = pattern(4 * 1024 * 1024, 99);
    {
        let mut setup = Client::new(TcpStream::connect(addr).await.unwrap());
        assert_eq!(setup.send_cmd(&[b"SET", b"kv:4m", &payload]).await, Resp::ok());
    }

    let expected = Arc::new(payload);
    let mut joins = Vec::with_capacity(16);
    for _ in 0..16 {
        let expected = Arc::clone(&expected);
        joins.push(tokio::spawn(async move {
            let mut c = Client::new(TcpStream::connect(addr).await.unwrap());
            for _ in 0..3 {
                let reply = c.send_cmd(&[b"GET", b"kv:4m"]).await;
                match reply {
                    Resp::Bulk(got) => {
                        assert_eq!(got.len(), expected.len());
                        assert_eq!(&got[..], &expected[..]);
                    }
                    other => panic!("expected 4 MB bulk reply, got {other:?}"),
                }
            }
        }));
    }
    for j in joins {
        j.await.unwrap();
    }

    let _ = stop.send(());
    task.await.unwrap();
}
