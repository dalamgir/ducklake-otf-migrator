//! `sslmode` against the local Postgres (`DLM_TEST_PG`). The server has
//! TLS on (a self-signed `localhost` certificate), so the plain-text
//! fallback of `prefer` is tested through a proxy that answers the
//! SSLRequest with `N` like a server without TLS, then relays bytes.

use dlm_ducklake::CatalogConfig;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn dsn() -> Option<String> {
    let dsn = std::env::var("DLM_TEST_PG").ok();
    if dsn.is_none() {
        eprintln!("note: DLM_TEST_PG is unset; skipping");
    }
    dsn
}

/// Whether the session is encrypted, per `pg_stat_ssl`.
async fn session_ssl(dsn: &str) -> dlm_model::Result<String> {
    let config = CatalogConfig::parse(&format!("postgres:{dsn}"), None)?;
    let mut backend = config.open_backend().await?;
    let rows = backend
        .query("SELECT ssl::text FROM pg_stat_ssl WHERE pid = pg_backend_pid()", &[])
        .await?;
    Ok(rows[0][0].as_string().unwrap())
}

/// `show ssl` and `show ssl_cert_file` on the server.
async fn server_tls(dsn: &str) -> (bool, String) {
    let config = CatalogConfig::parse(&format!("postgres:{dsn} sslmode=disable"), None).unwrap();
    let mut backend = config.open_backend().await.unwrap();
    let on = backend.query("SHOW ssl", &[]).await.unwrap()[0][0].as_string().unwrap() == "on";
    let cert = backend.query("SHOW ssl_cert_file", &[]).await.unwrap()[0][0]
        .as_string()
        .unwrap();
    (on, cert)
}

/// The DSN with `host`/`port` replaced.
fn with_host(dsn: &str, host: &str, port: u16) -> String {
    let kept: Vec<&str> = dsn
        .split_whitespace()
        .filter(|kv| !kv.starts_with("host=") && !kv.starts_with("port=") && !kv.starts_with("hostaddr="))
        .collect();
    format!("{} host={host} port={port}", kept.join(" "))
}

fn host_port(dsn: &str) -> (String, u16) {
    let cfg: tokio_postgres::Config = dsn.parse().unwrap();
    let host = match &cfg.get_hosts()[0] {
        tokio_postgres::config::Host::Tcp(h) => h.clone(),
        #[allow(unreachable_patterns)]
        _ => "127.0.0.1".to_string(),
    };
    (host, cfg.get_ports().first().copied().unwrap_or(5432))
}

/// A proxy to the real server that declines TLS: returns its port.
async fn no_tls_proxy(upstream: (String, u16)) -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                return;
            };
            let upstream = upstream.clone();
            tokio::spawn(async move {
                let mut server = tokio::net::TcpStream::connect((upstream.0.as_str(), upstream.1))
                    .await
                    .unwrap();
                loop {
                    let mut head = [0u8; 8];
                    if client.read_exact(&mut head).await.is_err() {
                        return;
                    }
                    // SSLRequest: length 8, code 80877103.
                    if head == [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f] {
                        client.write_all(b"N").await.unwrap();
                        continue;
                    }
                    server.write_all(&head).await.unwrap();
                    break;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
        }
    });
    port
}

#[tokio::test]
async fn disable_connects_in_plain_text() {
    let Some(dsn) = dsn() else { return };
    assert_eq!(session_ssl(&format!("{dsn} sslmode=disable")).await.unwrap(), "false");
}

#[tokio::test]
async fn prefer_falls_back_without_server_tls() {
    let Some(dsn) = dsn() else { return };
    let port = no_tls_proxy(host_port(&dsn)).await;
    let proxied = with_host(&dsn, "127.0.0.1", port);
    assert_eq!(
        session_ssl(&format!("{proxied} sslmode=prefer")).await.unwrap(),
        "false"
    );
    // No sslmode means prefer.
    assert_eq!(session_ssl(&proxied).await.unwrap(), "false");
    for mode in ["require", "verify-ca", "verify-full"] {
        let err = session_ssl(&format!("{proxied} sslmode={mode}"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("connecting to Postgres"), "{mode}: {err}");
        assert!(!err.contains("password=postgres"), "{mode}: {err}");
    }
}

#[tokio::test]
async fn prefer_and_require_use_server_tls() {
    let Some(dsn) = dsn() else { return };
    let (on, _) = server_tls(&dsn).await;
    if !on {
        eprintln!("note: the server has ssl=off; skipping");
        return;
    }
    assert_eq!(session_ssl(&format!("{dsn} sslmode=prefer")).await.unwrap(), "true");
    assert_eq!(session_ssl(&dsn).await.unwrap(), "true");
    // require checks no certificate, like libpq.
    assert_eq!(session_ssl(&format!("{dsn} sslmode=require")).await.unwrap(), "true");
    // verify-full by IP: the certificate (snakeoil names `localhost`) does
    // not match, whichever store trusts it (here the system store loads
    // /etc/ssl/certs, which holds the snakeoil certificate itself).
    let (_, port) = host_port(&dsn);
    let err = session_ssl(&format!("{} sslmode=verify-full", with_host(&dsn, "127.0.0.1", port)))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("connecting to Postgres"), "{err}");
}

#[tokio::test]
async fn verify_modes_with_sslrootcert() {
    let Some(dsn) = dsn() else { return };
    let (on, cert) = server_tls(&dsn).await;
    if !on || std::fs::read(&cert).is_err() {
        eprintln!("note: server TLS off or its certificate {cert} unreadable; skipping");
        return;
    }
    let (_, port) = host_port(&dsn);
    let pem = std::fs::read_to_string(&cert).unwrap();
    // The certificate names only `localhost` (snakeoil); skip otherwise.
    let by_ip = with_host(&dsn, "127.0.0.1", port);
    let by_name = with_host(&dsn, "localhost", port);
    let root = format!("sslrootcert='{cert}'");
    assert!(!pem.is_empty());
    // verify-ca: the chain is checked, the name is not.
    assert_eq!(
        session_ssl(&format!("{by_ip} sslmode=verify-ca {root}")).await.unwrap(),
        "true"
    );
    // require with a root cert behaves as verify-ca.
    assert_eq!(
        session_ssl(&format!("{by_ip} sslmode=require {root}")).await.unwrap(),
        "true"
    );
    match session_ssl(&format!("{by_name} sslmode=verify-full {root}")).await {
        Ok(ssl) => {
            assert_eq!(ssl, "true");
            // The same certificate does not name 127.0.0.1.
            let err = session_ssl(&format!("{by_ip} sslmode=verify-full {root}"))
                .await
                .unwrap_err()
                .to_string();
            assert!(err.contains("connecting to Postgres"), "{err}");
        }
        Err(e) => eprintln!("note: certificate does not name localhost ({e}); host check not exercised"),
    }
}
