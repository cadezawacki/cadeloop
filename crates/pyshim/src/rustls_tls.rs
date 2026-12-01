//! HTTPS for the native HTTP engine with rustls (ADR-51).
//!
//! The engine's other TLS path drives OpenSSL through Python's `ssl`
//! module: an `SSLObject` over a pair of `MemoryBIO`s, every record a
//! round trip through the interpreter outside the state cell. That is
//! what an `ssl.SSLContext` passed to `serve(ssl=...)` gets, and the only
//! thing it can get -- a context's certificate and key cannot be read
//! back out of it.
//!
//! When cadeloop loads the certificate itself (`ssl_certfile` /
//! `ssl_keyfile`), it builds a rustls `ServerConfig` instead, and each
//! connection's session is a `rustls::ServerConnection` driven from Rust:
//! ciphertext in, plaintext out, inside the state cell with no Python
//! call per record. Responses are encrypted where they are queued.
//!
//! The policy is rustls's own safe defaults: TLS 1.2 and 1.3, its cipher
//! suites, ALPN fixed to `http/1.1` (the engine speaks nothing else),
//! stateless TLS 1.3 session tickets, and client certificates verified
//! against a CA file when asked for.

use std::io::{Read, Write};
use std::sync::Arc;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ServerConfig, ServerConnection, WebPkiClientVerifier};
use rustls::RootCertStore;

/// A rustls server configuration, built once and shared by every
/// connection of a listener (`http_listen(tls=...)` takes it where it
/// takes an `ssl.SSLContext`).
#[pyclass(frozen, module = "cadeloop._core")]
pub struct RustlsConfig {
    pub(crate) config: Arc<ServerConfig>,
}

#[pymethods]
impl RustlsConfig {
    fn __repr__(&self) -> String {
        "<RustlsConfig http/1.1>".to_string()
    }
}

fn file_error(what: &str, path: &str, err: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(format!("{what} {path:?}: {err}"))
}

fn certificates(path: &str, what: &str) -> PyResult<Vec<CertificateDer<'static>>> {
    std::fs::metadata(path).map_err(|e| PyOSError::new_err(format!("{what} {path:?}: {e}")))?;
    let certs = CertificateDer::pem_file_iter(path)
        .map_err(|e| file_error(what, path, e))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| file_error(what, path, e))?;
    if certs.is_empty() {
        return Err(file_error(what, path, "no PEM certificate in it"));
    }
    Ok(certs)
}

/// Build a server configuration from PEM files.
///
/// `client_auth`: `"none"`, `"optional"` (a certificate is verified if the
/// client sends one) or `"required"`; the last two verify against the CA
/// certificates in `ca_certs`. An encrypted private key is refused --
/// rustls does not decrypt keys; that case is for the OpenSSL backend.
#[pyfunction]
#[pyo3(signature = (certfile, keyfile, *, ca_certs=None, client_auth="none"))]
pub fn rustls_server_config(
    certfile: &str,
    keyfile: &str,
    ca_certs: Option<&str>,
    client_auth: &str,
) -> PyResult<RustlsConfig> {
    let chain = certificates(certfile, "ssl_certfile")?;
    std::fs::metadata(keyfile).map_err(|e| PyOSError::new_err(format!("ssl_keyfile {keyfile:?}: {e}")))?;
    let key = PrivateKeyDer::from_pem_file(keyfile).map_err(|e| match e {
        rustls::pki_types::pem::Error::NoItemsFound => file_error(
            "ssl_keyfile",
            keyfile,
            "no unencrypted PEM private key in it (an encrypted key needs tls_backend='openssl')",
        ),
        other => file_error("ssl_keyfile", keyfile, other),
    })?;
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| PyValueError::new_err(format!("TLS configuration: {e}")))?;
    let builder = match client_auth {
        "none" => builder.with_no_client_auth(),
        "optional" | "required" => {
            let Some(ca_path) = ca_certs else {
                return Err(PyValueError::new_err(
                    "client certificates are verified against ssl_ca_certs: set it",
                ));
            };
            let mut roots = RootCertStore::empty();
            for cert in certificates(ca_path, "ssl_ca_certs")? {
                roots.add(cert).map_err(|e| file_error("ssl_ca_certs", ca_path, e))?;
            }
            let mut verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
            if client_auth == "optional" {
                verifier = verifier.allow_unauthenticated();
            }
            let verifier = verifier
                .build()
                .map_err(|e| PyValueError::new_err(format!("client certificate verification: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "client_auth must be 'none', 'optional' or 'required', got {other:?}"
            )))
        }
    };
    let mut config = builder
        .with_single_cert(chain, key)
        .map_err(|e| PyValueError::new_err(format!("ssl_certfile/ssl_keyfile: {e}")))?;
    // The engine is HTTP/1.1 only: offering h2 would have a client that
    // prefers it negotiate a protocol nobody here speaks.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    // TLS 1.3 resumption, as OpenSSL offers it by default.
    config.ticketer = rustls::crypto::ring::Ticketer::new()
        .map_err(|e| PyValueError::new_err(format!("TLS session tickets: {e}")))?;
    Ok(RustlsConfig { config: Arc::new(config) })
}

pub(crate) fn new_session(config: &RustlsConfig) -> PyResult<ServerConnection> {
    ServerConnection::new(config.config.clone())
        .map_err(|e| PyValueError::new_err(format!("TLS session: {e}")))
}

/// Move every TLS record the session has to send into `out`.
fn drain(sess: &mut ServerConnection, out: &mut Vec<u8>) {
    while sess.wants_write() {
        // Into a Vec: cannot fail.
        if sess.write_tls(out).is_err() {
            break;
        }
    }
}

/// What a read from the peer came to.
pub(crate) enum Ingested {
    /// The session goes on. `peer_closed`: its `close_notify` arrived.
    Ok { peer_closed: bool },
    /// A protocol or handshake failure: the alert, if any, is in `out`,
    /// and the connection is done.
    Failed,
}

/// Feed ciphertext from the peer: decrypted application data is appended
/// to `plaintext`, and whatever the session must send back (handshake
/// messages, tickets, alerts) to `out`.
pub(crate) fn ingest(
    sess: &mut ServerConnection,
    data: &[u8],
    plaintext: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> Ingested {
    let mut rest = data;
    let mut peer_closed = false;
    while !rest.is_empty() {
        match sess.read_tls(&mut rest) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => {
                drain(sess, out);
                return Ingested::Failed;
            }
        }
        let state = match sess.process_new_packets() {
            Ok(state) => state,
            Err(_) => {
                drain(sess, out); // the alert that says why
                return Ingested::Failed;
            }
        };
        let n = state.plaintext_bytes_to_read();
        if n > 0 {
            let start = plaintext.len();
            plaintext.resize(start + n, 0);
            if sess.reader().read_exact(&mut plaintext[start..]).is_err() {
                plaintext.truncate(start);
                drain(sess, out);
                return Ingested::Failed;
            }
        }
        peer_closed |= state.peer_has_closed();
    }
    drain(sess, out);
    Ingested::Ok { peer_closed }
}

/// Encrypt `data` into `out`. Returns how much of it the session took:
/// all of it, unless the session can no longer send (after a failure).
pub(crate) fn encrypt(sess: &mut ServerConnection, data: &[u8], out: &mut Vec<u8>) -> usize {
    let mut taken = 0;
    while taken < data.len() {
        // Records go out to `out` after every write, so rustls's own
        // send buffer never fills and a write never comes back short for
        // that reason.
        let n = sess.writer().write(&data[taken..]).unwrap_or(0);
        drain(sess, out);
        if n == 0 {
            break;
        }
        taken += n;
    }
    taken
}

/// The session's `close_notify` alert, into `out`.
pub(crate) fn close_notify(sess: &mut ServerConnection, out: &mut Vec<u8>) {
    sess.send_close_notify();
    drain(sess, out);
}
