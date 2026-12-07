//! TLS for Postgres catalogs, following libpq's `sslmode` semantics
//! (<https://www.postgresql.org/docs/current/libpq-ssl.html>, table
//! "SSL Mode Descriptions"):
//!
//! | sslmode       | TLS                         | certificate check                   |
//! |---------------|-----------------------------|-------------------------------------|
//! | `disable`     | never                       | -                                   |
//! | `allow`       | treated as `prefer`         | none                                |
//! | `prefer` (default) | if the server offers it, else plain | none                  |
//! | `require`     | always                      | none, or as `verify-ca` when `sslrootcert` is set |
//! | `verify-ca`   | always                      | chain to a trusted root             |
//! | `verify-full` | always                      | chain and host name                 |
//!
//! Trusted roots for `verify-*`: the file named by `sslrootcert` (PEM), or
//! the system store (`rustls-native-certs`) plus the Mozilla roots
//! (`webpki-roots`) when it is unset; `sslrootcert=system` means the
//! system store only (libpq 16).
//!
//! tokio-postgres only knows `disable|prefer|require` and rejects
//! `sslrootcert`, so [`split_tls_params`] takes both out of the DSN before
//! tokio-postgres parses it. The DuckDB ATTACH string keeps the original DSN:
//! libpq understands every parameter itself.

use crate::connection::dsn_pairs;
use dlm_model::{DlmError, Result};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
    Disable,
    #[default]
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SslMode {
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s.trim().to_ascii_lowercase().as_str() {
            "disable" => SslMode::Disable,
            // libpq tries plain first, then TLS; TLS first connects in the
            // same cases and is safer.
            "allow" | "prefer" => SslMode::Prefer,
            "require" => SslMode::Require,
            "verify-ca" => SslMode::VerifyCa,
            "verify-full" => SslMode::VerifyFull,
            other => {
                return Err(DlmError::Config(format!(
                    "invalid sslmode '{other}': expected disable, prefer, require, verify-ca or verify-full"
                )));
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootCert {
    /// A PEM file of trusted CA certificates.
    File(PathBuf),
    /// `sslrootcert=system`: the operating system's store.
    System,
}

/// TLS parameters taken out of a Postgres DSN.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PgTls {
    pub mode: SslMode,
    pub root_cert: Option<RootCert>,
}

/// How the server certificate is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CertCheck {
    None,
    Chain,
    ChainAndHost,
}

impl PgTls {
    /// The certificate check libpq applies for this mode and root cert.
    pub fn cert_check(&self) -> CertCheck {
        match self.mode {
            SslMode::Disable | SslMode::Prefer => CertCheck::None,
            SslMode::Require if self.root_cert.is_some() => CertCheck::Chain,
            SslMode::Require => CertCheck::None,
            SslMode::VerifyCa => CertCheck::Chain,
            SslMode::VerifyFull => CertCheck::ChainAndHost,
        }
    }

    /// tokio-postgres' own mode: whether TLS is tried and whether it is
    /// required.
    pub fn tokio_mode(&self) -> tokio_postgres::config::SslMode {
        use tokio_postgres::config::SslMode as T;
        match self.mode {
            SslMode::Disable => T::Disable,
            SslMode::Prefer => T::Prefer,
            SslMode::Require | SslMode::VerifyCa | SslMode::VerifyFull => T::Require,
        }
    }

    /// The rustls client config for this mode.
    pub fn client_config(&self) -> Result<ClientConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| DlmError::Config(format!("TLS setup: {e}")))?;
        let check = self.cert_check();
        if check == CertCheck::None {
            return Ok(builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoCertCheck(provider)))
                .with_no_client_auth());
        }
        let roots = Arc::new(self.roots()?);
        if check == CertCheck::ChainAndHost {
            return Ok(builder.with_root_certificates(roots).with_no_client_auth());
        }
        let inner = WebPkiServerVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|e| DlmError::Config(format!("TLS setup: {e}")))?;
        Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(ChainOnly(inner)))
            .with_no_client_auth())
    }

    fn roots(&self) -> Result<RootCertStore> {
        let mut roots = RootCertStore::empty();
        match &self.root_cert {
            Some(RootCert::File(path)) => {
                let pem = std::fs::read(path)
                    .map_err(|e| DlmError::Config(format!("can't read sslrootcert {}: {e}", path.display())))?;
                for cert in CertificateDer::pem_slice_iter(&pem) {
                    let cert = cert.map_err(|e| DlmError::Config(format!("sslrootcert {}: {e}", path.display())))?;
                    roots
                        .add(cert)
                        .map_err(|e| DlmError::Config(format!("sslrootcert {}: {e}", path.display())))?;
                }
                if roots.is_empty() {
                    return Err(DlmError::Config(format!(
                        "sslrootcert {} holds no certificate",
                        path.display()
                    )));
                }
            }
            Some(RootCert::System) => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
                if roots.is_empty() {
                    return Err(DlmError::Config(
                        "sslrootcert=system but the system certificate store is empty".into(),
                    ));
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            }
        }
        Ok(roots)
    }
}

/// Split a libpq DSN (`key=value ...`) or `postgres://` URL into the DSN
/// tokio-postgres accepts (without `sslmode`/`sslrootcert`) and the TLS
/// settings. A missing `sslmode` means `prefer`, as in libpq.
pub fn split_tls_params(dsn: &str) -> Result<(String, PgTls)> {
    let mut mode = None;
    let mut root = None;
    let mut take = |k: &str, v: &str| -> Result<bool> {
        match k {
            "sslmode" => mode = Some(SslMode::parse(v)?),
            "sslrootcert" => {
                root = match v {
                    "" => None,
                    "system" => Some(RootCert::System),
                    path => Some(RootCert::File(PathBuf::from(path))),
                }
            }
            _ => return Ok(false),
        }
        Ok(true)
    };
    let trimmed = dsn.trim();
    let rest = if trimmed.starts_with("postgres://") || trimmed.starts_with("postgresql://") {
        match trimmed.split_once('?') {
            None => trimmed.to_string(),
            Some((base, query)) => {
                let mut kept = Vec::new();
                for param in query.split('&').filter(|p| !p.is_empty()) {
                    let (k, v) = param.split_once('=').unwrap_or((param, ""));
                    if !take(&percent_decode(k), &percent_decode(v))? {
                        kept.push(param);
                    }
                }
                if kept.is_empty() {
                    base.to_string()
                } else {
                    format!("{base}?{}", kept.join("&"))
                }
            }
        }
    } else {
        let mut kept = Vec::new();
        for (k, v) in dsn_pairs(trimmed) {
            if !take(&k, &v)? {
                kept.push(format!("{k}={}", quote_dsn_value(&v)));
            }
        }
        kept.join(" ")
    };
    let tls = PgTls {
        mode: mode.unwrap_or_default(),
        root_cert: root,
    };
    Ok((rest, tls))
}

/// Quote a libpq DSN value when it is empty or has spaces, quotes or
/// backslashes.
fn quote_dsn_value(v: &str) -> String {
    if !v.is_empty() && !v.chars().any(|c| c.is_whitespace() || c == '\'' || c == '\\') {
        return v.to_string();
    }
    format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let Ok(hex) = std::str::from_utf8(&b[i + 1..i + 3])
            && let Ok(v) = u8::from_str_radix(hex, 16)
        {
            out.push(v);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `prefer`/`require` without a root cert: libpq encrypts but does not
/// check the certificate. Handshake signatures are still verified.
#[derive(Debug)]
struct NoCertCheck(Arc<CryptoProvider>);

impl ServerCertVerifier for NoCertCheck {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// `verify-ca`: the chain must lead to a trusted root; the host name is not
/// checked.
#[derive(Debug)]
struct ChainOnly(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for ChainOnly {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_prefer() {
        let (dsn, tls) = split_tls_params("host=db user=u password='a b' dbname=x").unwrap();
        assert_eq!(tls, PgTls::default());
        assert_eq!(tls.mode, SslMode::Prefer);
        assert_eq!(dsn, "host=db user=u password='a b' dbname=x");
        assert!(dsn.parse::<tokio_postgres::Config>().is_ok());
    }

    #[test]
    fn key_value_dsn() {
        for (raw, mode) in [
            ("disable", SslMode::Disable),
            ("allow", SslMode::Prefer),
            ("prefer", SslMode::Prefer),
            ("require", SslMode::Require),
            ("verify-ca", SslMode::VerifyCa),
            ("VERIFY-FULL", SslMode::VerifyFull),
        ] {
            let (dsn, tls) = split_tls_params(&format!("host=db sslmode={raw} user=u")).unwrap();
            assert_eq!(tls.mode, mode, "{raw}");
            assert_eq!(dsn, "host=db user=u");
        }
        let (dsn, tls) =
            split_tls_params("host=db sslmode=verify-full sslrootcert='/etc/my certs/ca.pem' password='p\\'q'")
                .unwrap();
        assert_eq!(tls.root_cert, Some(RootCert::File("/etc/my certs/ca.pem".into())));
        assert_eq!(dsn, "host=db password='p\\'q'");
        let cfg: tokio_postgres::Config = dsn.parse().unwrap();
        assert_eq!(cfg.get_password(), Some(&b"p'q"[..]));
        let (_, tls) = split_tls_params("host=db sslrootcert=system sslmode=verify-full").unwrap();
        assert_eq!(tls.root_cert, Some(RootCert::System));
        assert!(split_tls_params("host=db sslmode=sometimes").is_err());
    }

    #[test]
    fn url_dsn() {
        let (dsn, tls) = split_tls_params(
            "postgres://u:p@db:5432/x?sslmode=verify-ca&application_name=a&sslrootcert=%2Ftmp%2Fca%20x.pem",
        )
        .unwrap();
        assert_eq!(tls.mode, SslMode::VerifyCa);
        assert_eq!(tls.root_cert, Some(RootCert::File("/tmp/ca x.pem".into())));
        assert_eq!(dsn, "postgres://u:p@db:5432/x?application_name=a");
        assert!(dsn.parse::<tokio_postgres::Config>().is_ok());
        let (dsn, tls) = split_tls_params("postgresql://db/x?sslmode=disable").unwrap();
        assert_eq!((dsn.as_str(), tls.mode), ("postgresql://db/x", SslMode::Disable));
        let (dsn, tls) = split_tls_params("postgres://db/x").unwrap();
        assert_eq!((dsn.as_str(), tls.mode), ("postgres://db/x", SslMode::Prefer));
    }

    #[test]
    fn libpq_cert_checks() {
        let t = |mode, root: Option<RootCert>| PgTls { mode, root_cert: root }.cert_check();
        let file = || Some(RootCert::File("/x".into()));
        assert_eq!(t(SslMode::Prefer, None), CertCheck::None);
        assert_eq!(t(SslMode::Require, None), CertCheck::None);
        assert_eq!(t(SslMode::Require, file()), CertCheck::Chain);
        assert_eq!(t(SslMode::VerifyCa, None), CertCheck::Chain);
        assert_eq!(t(SslMode::VerifyFull, file()), CertCheck::ChainAndHost);
        use tokio_postgres::config::SslMode as T;
        assert_eq!(PgTls::default().tokio_mode(), T::Prefer);
        assert_eq!(
            PgTls {
                mode: SslMode::VerifyCa,
                root_cert: None
            }
            .tokio_mode(),
            T::Require
        );
    }

    #[test]
    fn client_configs_build() {
        for mode in [
            SslMode::Prefer,
            SslMode::Require,
            SslMode::VerifyCa,
            SslMode::VerifyFull,
        ] {
            PgTls { mode, root_cert: None }.client_config().unwrap();
        }
        let missing = PgTls {
            mode: SslMode::VerifyFull,
            root_cert: Some(RootCert::File("/nonexistent/ca.pem".into())),
        };
        assert!(missing.client_config().is_err());
        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "not a cert").unwrap();
        let bad = PgTls {
            mode: SslMode::VerifyCa,
            root_cert: Some(RootCert::File(empty)),
        };
        assert!(bad.client_config().is_err());
    }
}
