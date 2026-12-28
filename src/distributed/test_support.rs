//! Shared test helpers for the distributed control-plane integration tests.
//!
//! Provides a minimal, deterministic HTTP/1.1 target on loopback that records
//! every request it serves, so worker and master tests can drive real traffic
//! without external dependencies.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Spawn a minimal HTTP/1.1 responder on loopback that records each request.
///
/// Returns the base URL, a request counter, a shutdown token and the task
/// handle. The caller must cancel the token and await the handle to stop it.
pub async fn spawn_http_target() -> (String, Arc<AtomicUsize>, CancellationToken, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();

    let hits_task = Arc::clone(&hits);
    let cancel_task = cancel.clone();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_task.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else { break };
                    let hits = Arc::clone(&hits_task);
                    tokio::spawn(async move {
                        if serve_one(&mut socket).await.is_ok() {
                            hits.fetch_add(1, Ordering::SeqCst);
                        }
                    });
                }
            }
        }
    });

    (format!("http://{addr}"), hits, cancel, handle)
}

static NEXT_TLS_FIXTURE: AtomicU64 = AtomicU64::new(0);

/// Locally generated CA, server, and client certificates for TLS tests.
pub(crate) struct TlsFixture {
    pub dir: PathBuf,
    pub ca_cert: PathBuf,
    pub server_cert: PathBuf,
    pub server_key: PathBuf,
    pub client_cert: PathBuf,
    pub client_key: PathBuf,
}

impl TlsFixture {
    pub(crate) fn generate() -> Self {
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params.key_usages = vec![
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
        ];
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = ca_params.self_signed(&ca_key).unwrap();
        let ca_pem = ca_cert.pem();
        let issuer = Issuer::new(ca_params, ca_key);

        let (server_cert_pem, server_key_pem) = issue_leaf(
            &issuer,
            &["127.0.0.1", "localhost"],
            ExtendedKeyUsagePurpose::ServerAuth,
        );
        let (client_cert_pem, client_key_pem) = issue_leaf(
            &issuer,
            &["worker.test"],
            ExtendedKeyUsagePurpose::ClientAuth,
        );

        let id = NEXT_TLS_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("strobengine-tls-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, contents: &str| {
            let path = dir.join(name);
            std::fs::write(&path, contents).unwrap();
            path
        };

        Self {
            ca_cert: write("ca.pem", &ca_pem),
            server_cert: write("server.pem", &server_cert_pem),
            server_key: write("server-key.pem", &server_key_pem),
            client_cert: write("client.pem", &client_cert_pem),
            client_key: write("client-key.pem", &client_key_pem),
            dir,
        }
    }
}

impl Drop for TlsFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn issue_leaf(
    issuer: &Issuer<'_, KeyPair>,
    sans: &[&str],
    usage: ExtendedKeyUsagePurpose,
) -> (String, String) {
    let names: Vec<String> = sans.iter().map(|name| (*name).to_string()).collect();
    let mut params = CertificateParams::new(names).unwrap();
    params.key_usages.push(KeyUsagePurpose::DigitalSignature);
    params.extended_key_usages.push(usage);
    let key = KeyPair::generate().unwrap();
    let cert = params.signed_by(&key, issuer).unwrap();
    (cert.pem(), key.serialize_pem())
}

/// Serve exactly one HTTP/1.1 request on `socket` and close.
async fn serve_one(socket: &mut TcpStream) -> std::io::Result<()> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 1024];

    let header_end = loop {
        if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
            break pos + 4;
        }
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let headers = String::from_utf8_lossy(&buf[..header_end]);
    let content_length = parse_content_length(&headers);
    let mut consumed_body = buf.len() - header_end;
    while consumed_body < content_length {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        consumed_body += n;
    }

    let body = b"{\"ok\":true}";
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.write_all(body).await?;
    socket.flush().await?;
    Ok(())
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn parse_content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_length_parsing_is_case_insensitive() {
        assert_eq!(parse_content_length("Content-Length: 42\r\nHost: x"), 42);
        assert_eq!(parse_content_length("content-length:7\r\n"), 7);
        assert_eq!(parse_content_length("Host: x"), 0);
    }

    #[test]
    fn find_subslice_locates_separator() {
        assert_eq!(find_subslice(b"abc\r\n\r\nxyz", b"\r\n\r\n"), Some(3));
        assert_eq!(find_subslice(b"no separator", b"\r\n\r\n"), None);
    }
}
