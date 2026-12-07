//! Cloud store construction from [`crate::StorageConfig::options`] and the
//! environment.
//!
//! # Option keys
//!
//! Every builder starts from the provider's own environment variables
//! (`AmazonS3Builder::from_env` reads `AWS_*`, `GoogleCloudStorageBuilder::
//! from_env` reads `GOOGLE_*`, `MicrosoftAzureBuilder::from_env` reads
//! `AZURE_*`), then applies `StorageConfig::options`, which win.
//!
//! Options accept `object_store`'s own config keys verbatim (`aws_endpoint`,
//! `aws_region`, `google_service_account`, `azure_storage_account_key`, ...,
//! see `AmazonS3ConfigKey`, `GoogleConfigKey`, `AzureConfigKey`,
//! `ClientConfigKey`) and these aliases, named after Iceberg's FileIO
//! properties so catalog-provided properties can be passed straight through:
//!
//! | alias | object_store key | notes |
//! |---|---|---|
//! | `s3.endpoint` | `aws_endpoint` | MinIO: `http://host:9000` |
//! | `s3.region`, `client.region` | `aws_region` | |
//! | `s3.access-key-id` | `aws_access_key_id` | |
//! | `s3.secret-access-key` | `aws_secret_access_key` | |
//! | `s3.session-token` | `aws_session_token` | |
//! | `s3.path-style-access` | `aws_virtual_hosted_style_request` (negated) | `true` for MinIO |
//! | `s3.anonymous` | `aws_skip_signature` | public buckets |
//! | `s3.allow-http` | `allow_http` | plain-HTTP endpoints |
//! | `s3.requester-pays` | `aws_request_payer` | |
//! | `gcs.service-account-path` | `google_service_account` | path to JSON key |
//! | `gcs.service-account-key` | `google_service_account_key` | inline JSON key |
//! | `gcs.application-credentials` | `google_application_credentials` | |
//! | `gcs.anonymous` | `google_skip_signature` | |
//! | `adls.account-name`, `azure.account-name` | `azure_storage_account_name` | |
//! | `adls.account-key`, `azure.account-key` | `azure_storage_account_key` | |
//! | `adls.sas-token`, `azure.sas-token` | `azure_storage_sas_key` | |
//! | `azure.endpoint` | `azure_endpoint` | Azurite etc. |
//! | `azure.anonymous` | `azure_skip_signature` | |
//! | `azure.use-emulator` | `azure_storage_use_emulator` | |
//! | `allow-http` | `allow_http` | all providers |
//!
//! Keys starting with `aws_`/`s3.` apply only to S3, `google_`/`gcs.` only to
//! GCS, `azure_`/`adls.`/`azure.` only to Azure; unprefixed keys
//! (`allow_http`, `timeout`, `connect_timeout`, `proxy_url`, ...) apply to all.
//! A key a provider does not recognise is a [`DlmError::Config`] error when
//! that provider's store is first built.

use crate::retry::RetryPolicy;
use dlm_model::{DlmError, Result};
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Provider {
    S3,
    Gcs,
    Azure,
}

impl Provider {
    pub(crate) fn for_scheme(scheme: &str) -> Option<Provider> {
        match scheme {
            "s3" | "s3a" | "s3n" => Some(Provider::S3),
            "gs" | "gcs" => Some(Provider::Gcs),
            "az" | "azure" | "abfs" | "abfss" | "adl" => Some(Provider::Azure),
            _ => None,
        }
    }
}

/// Translate an alias to `object_store`'s key (and value), if it is one.
fn alias(key: &str, value: &str) -> Option<(&'static str, String)> {
    let v = value.to_string();
    let negate = |v: &str| match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => "false".to_string(),
        "false" | "0" | "no" => "true".to_string(),
        other => other.to_string(),
    };
    Some(match key {
        "s3.endpoint" => ("aws_endpoint", v),
        "s3.region" | "client.region" => ("aws_region", v),
        "s3.access-key-id" => ("aws_access_key_id", v),
        "s3.secret-access-key" => ("aws_secret_access_key", v),
        "s3.session-token" => ("aws_session_token", v),
        "s3.path-style-access" => ("aws_virtual_hosted_style_request", negate(value)),
        "s3.anonymous" => ("aws_skip_signature", v),
        "s3.allow-http" => ("aws_allow_http", v),
        "s3.requester-pays" => ("aws_request_payer", v),
        "gcs.service-account-path" => ("google_service_account", v),
        "gcs.service-account-key" => ("google_service_account_key", v),
        "gcs.application-credentials" => ("google_application_credentials", v),
        "gcs.anonymous" => ("google_skip_signature", v),
        "adls.account-name" | "azure.account-name" => ("azure_storage_account_name", v),
        "adls.account-key" | "azure.account-key" => ("azure_storage_account_key", v),
        "adls.sas-token" | "azure.sas-token" => ("azure_storage_sas_key", v),
        "azure.endpoint" => ("azure_endpoint", v),
        "azure.anonymous" => ("azure_skip_signature", v),
        "azure.use-emulator" => ("azure_storage_use_emulator", v),
        "allow-http" => ("allow_http", v),
        _ => return None,
    })
}

fn key_provider(key: &str) -> Option<Provider> {
    if key.starts_with("aws_") || key.starts_with("s3.") {
        Some(Provider::S3)
    } else if key.starts_with("google_") || key.starts_with("gcs.") {
        Some(Provider::Gcs)
    } else if key.starts_with("azure_") || key.starts_with("adls.") || key.starts_with("azure.") {
        Some(Provider::Azure)
    } else {
        None
    }
}

/// The options relevant to `provider`, aliases resolved, in key order.
pub(crate) fn provider_options(provider: Provider, options: &BTreeMap<String, String>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (k, v) in options {
        let k = k.trim();
        let (key, value) = match alias(k, v) {
            Some((key, value)) => (key.to_string(), value),
            None => (k.to_ascii_lowercase(), v.clone()),
        };
        match key_provider(&key) {
            Some(p) if p != provider => continue,
            _ => out.push((key, value)),
        }
    }
    out
}

fn bad_key(key: &str, provider: Provider) -> DlmError {
    DlmError::Config(format!("storage option '{key}' is not a valid {provider:?} option"))
}

/// Build the store serving `root` (`scheme://authority`).
pub(crate) fn build_store(
    root: &str,
    provider: Provider,
    options: &BTreeMap<String, String>,
    retry: &RetryPolicy,
) -> Result<Arc<dyn ObjectStore>> {
    let opts = provider_options(provider, options);
    let build_err = |e: object_store::Error| DlmError::Config(format!("{root}: {e}"));
    Ok(match provider {
        Provider::S3 => {
            let mut b = AmazonS3Builder::from_env().with_url(root);
            for (k, v) in opts {
                let key = AmazonS3ConfigKey::from_str(&k).map_err(|_| bad_key(&k, provider))?;
                b = b.with_config(key, v);
            }
            Arc::new(b.with_retry(retry.object_store_config()).build().map_err(build_err)?)
        }
        Provider::Gcs => {
            let mut b = GoogleCloudStorageBuilder::from_env().with_url(root);
            for (k, v) in opts {
                let key = GoogleConfigKey::from_str(&k).map_err(|_| bad_key(&k, provider))?;
                b = b.with_config(key, v);
            }
            Arc::new(b.with_retry(retry.object_store_config()).build().map_err(build_err)?)
        }
        Provider::Azure => {
            let mut b = MicrosoftAzureBuilder::from_env().with_url(root);
            for (k, v) in opts {
                let key = AzureConfigKey::from_str(&k).map_err(|_| bad_key(&k, provider))?;
                b = b.with_config(key, v);
            }
            Arc::new(b.with_retry(retry.object_store_config()).build().map_err(build_err)?)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts(kv: &[(&str, &str)]) -> BTreeMap<String, String> {
        kv.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn aliases_and_scoping() {
        let o = opts(&[
            ("s3.endpoint", "http://localhost:9000"),
            ("s3.path-style-access", "true"),
            ("s3.anonymous", "true"),
            ("allow_http", "true"),
            ("gcs.service-account-path", "/k.json"),
            ("azure_storage_account_name", "acct"),
            ("timeout", "30s"),
        ]);
        let s3 = provider_options(Provider::S3, &o);
        assert!(s3.contains(&("aws_endpoint".into(), "http://localhost:9000".into())));
        assert!(s3.contains(&("aws_virtual_hosted_style_request".into(), "false".into())));
        assert!(s3.contains(&("aws_skip_signature".into(), "true".into())));
        assert!(s3.contains(&("allow_http".into(), "true".into())));
        assert!(s3.contains(&("timeout".into(), "30s".into())));
        assert!(
            !s3.iter()
                .any(|(k, _)| k.starts_with("google") || k.starts_with("azure"))
        );
        let gcs = provider_options(Provider::Gcs, &o);
        assert!(gcs.contains(&("google_service_account".into(), "/k.json".into())));
        assert!(!gcs.iter().any(|(k, _)| k.starts_with("aws")));
    }

    #[test]
    fn builds_minio_style_s3_without_network() {
        let o = opts(&[
            ("s3.endpoint", "http://127.0.0.1:9000"),
            ("s3.region", "us-east-1"),
            ("s3.path-style-access", "true"),
            ("s3.allow-http", "true"),
            ("s3.access-key-id", "minio"),
            ("s3.secret-access-key", "minio123"),
        ]);
        build_store("s3://bucket", Provider::S3, &o, &RetryPolicy::default()).unwrap();
        let anon = opts(&[("s3.anonymous", "true"), ("aws_region", "us-west-2")]);
        build_store("s3://public", Provider::S3, &anon, &RetryPolicy::default()).unwrap();
    }

    #[test]
    fn builds_azure_and_rejects_bad_keys() {
        let o = opts(&[("azure.account-name", "acct"), ("azure.account-key", "a2V5")]);
        build_store(
            "abfss://c@acct.dfs.core.windows.net",
            Provider::Azure,
            &o,
            &RetryPolicy::default(),
        )
        .unwrap();
        let bad = opts(&[("aws_no_such_key", "x")]);
        let e = build_store("s3://b", Provider::S3, &bad, &RetryPolicy::default()).unwrap_err();
        assert!(matches!(e, DlmError::Config(_)), "{e}");
    }
}
