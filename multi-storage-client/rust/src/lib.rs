// SPDX-FileCopyrightText: Copyright (c) 2024 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use chrono::{DateTime, Utc};
use object_store::aws::{AmazonS3, AmazonS3Builder, Checksum};
use object_store::gcp::{GoogleCloudStorage, GoogleCloudStorageBuilder};
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use object_store::RetryConfig;
use object_store::BackoffConfig;
use object_store::{
    path::Path, Attribute, AttributeValue, Attributes, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutPayload, WriteMultipart,
};
use object_store::ClientOptions;
use object_store::limit::LimitStore;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyModule};
use pyo3::{Py, PyAny};
use pyo3::buffer::PyBuffer;
use pyo3::exceptions::PyException;
use pyo3_async_runtimes::tokio::future_into_py;
use pyo3_bytes::PyBytes;
use std::collections::{HashMap, VecDeque};
use std::error::Error as StdError;
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Duration;
use thiserror::Error;
use tokio::fs;
use tokio::io::AsyncReadExt;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use http::header::{HeaderName, HeaderValue};
use http::StatusCode;
use aws_smithy_http_client::{tls, Builder};
use aws_config::BehaviorVersion;

mod credentials;
mod download;
mod metadata;
#[cfg(feature = "rdma")]
mod cuobj;
mod types;
mod upload;

use credentials::{AwsCredentialsProvider, AwsSdkCredentialsProvider, GcpCredentialsProvider};
use types::{ByteRangeLike, ListResult, ObjectMetadata, RustRetryConfig};
use upload::{StoreTarget, StreamConfig, StreamCore, StreamError};

pyo3::create_exception!(multistorageclient_rust, RustRetryableError, PyException);
pyo3::create_exception!(multistorageclient_rust, RustClientError, PyException);

#[derive(Error, Debug)]
pub enum StorageError {
    #[error("Object store error: {0}")]
    ObjectStoreError(String),
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("Configuration error: {0}")]
    ConfigError(String),
    #[error("Invalid path: {0}")]
    InvalidPathError(String),
    #[error("Temp file error: {0}")]
    TempFileError(#[from] tempfile::PersistError),
    #[error("Connection error: {0}")]
    RetryExhaustedError(String),
    #[error("HTTP error: {0}")]
    HttpError(String, Option<u16>),
}

/// Extracts an HTTP status code from an `object_store::Error`.
///
/// Maps specific `object_store::Error` variants (e.g., `NotFound`, `PermissionDenied`)
/// to their corresponding HTTP status codes (e.g., 404, 403).
/// Returns `None` if the error doesn't map to a specific status code.
fn extract_status_code(err: &object_store::Error) -> Option<u16> {
    match err {
        object_store::Error::NotFound { .. } => return Some(StatusCode::NOT_FOUND.as_u16()),
        object_store::Error::NotModified { .. } => return Some(StatusCode::NOT_MODIFIED.as_u16()),
        object_store::Error::Precondition { .. } => return Some(StatusCode::PRECONDITION_FAILED.as_u16()),
        object_store::Error::AlreadyExists { .. } => return Some(StatusCode::CONFLICT.as_u16()),
        object_store::Error::PermissionDenied { .. } => return Some(StatusCode::FORBIDDEN.as_u16()),
        object_store::Error::Unauthenticated { .. } => return Some(StatusCode::UNAUTHORIZED.as_u16()),
        _ => {}
    }

    let mut source = err.source();
    while let Some(error) = source {
        // object_store's list errors hide the HTTP status inside a private retry error.
        if let Some(status) = error.to_string()
            .strip_prefix("Server returned non-2xx status code: ")
            .and_then(|message| message.split_whitespace().next())
            .and_then(|status| StatusCode::from_bytes(status.as_bytes()).ok()) {
            return Some(status.as_u16());
        }
        source = error.source();
    }
    None
}

/// Formats the full error chain into a readable string.
///
/// Iterates through the error causes (sources) and joins their string representations
/// with " -> " to provide a complete trace of the error context.
fn format_error_chain(err: &object_store::Error) -> String {
    let mut chain = vec![err.to_string()];
    let mut current = err.source();

    while let Some(source) = current {
        chain.push(source.to_string());
        current = source.source();
    }

    chain.join(" -> ")
}

impl From<object_store::Error> for StorageError {
    /// Converts an `object_store::Error` into a `StorageError`.
    ///
    /// This conversion:
    /// 1. Formats the entire error chain for better debugging.
    /// 2. Extracts HTTP status codes for specific error types (NotFound, PermissionDenied, etc.).
    /// 3. Classifies connection, credential, and missing ETag errors as `RetryExhaustedError`.
    /// 4. Wraps other errors as generic `ObjectStoreError`.
    fn from(err: object_store::Error) -> Self {
        let error_msg = format_error_chain(&err);

        // Attempt to extract status code from the error chain if it's an HTTP error
        let status_code = extract_status_code(&err);

        if let Some(code) = status_code {
            return StorageError::HttpError(error_msg, Some(code))
        } else {
            // These failures can be retried by the Python layer.
            if error_msg.contains("HTTP error: error sending request") ||
                error_msg.contains("HTTP error: request or response body error") ||
                error_msg.contains("Failed to refresh credentials") ||
                error_msg.contains("ETag Header missing from response") {
                return StorageError::RetryExhaustedError(error_msg)
            }

            // Let the Python layer to handle the extra retry
            return StorageError::ObjectStoreError(error_msg)
        }
    }
}

impl From<StorageError> for PyErr {
    /// Converts a `StorageError` into a Python exception `PyErr`.
    ///
    /// Maps Rust error variants to appropriate Python exceptions:
    /// - `ConfigError` -> `ValueError`
    /// - `RetryExhaustedError` -> `RustRetryableError` (custom Python exception)
    /// - `HttpError` -> `RustClientError` (custom Python exception with status code)
    /// - Others -> `RuntimeError`
    fn from(err: StorageError) -> PyErr {
        match err {
            StorageError::ConfigError(msg) => {
                pyo3::exceptions::PyValueError::new_err(msg)
            }
            StorageError::RetryExhaustedError(msg) => {
                RustRetryableError::new_err(msg)
            }
            StorageError::HttpError(msg, status) => {
                RustClientError::new_err((msg, status))
            }
            StorageError::InvalidPathError(msg) => {
                pyo3::exceptions::PyValueError::new_err(msg)
            }
            _ => {
                pyo3::exceptions::PyRuntimeError::new_err(err.to_string())
            }
        }
    }
}

// Multipart upload and download default settings
const DEFAULT_MULTIPART_CHUNKSIZE: usize = 32 * 1024 * 1024;
const DEFAULT_MAX_CONCURRENCY: usize = 8;

const S3_MAX_MULTIPART_PARTS: u64 = 10_000;
const S3_MIN_PART_SIZE_BYTES: usize = 5 * 1024 * 1024;
const S3_MAX_PART_SIZE_BYTES: u64 = 5 * 1024 * 1024 * 1024;

fn multipart_safe_chunk_size(object_size: u64, requested_chunk_size: usize) -> Result<usize, StorageError> {
    let max_object_multipart: u64 = S3_MAX_MULTIPART_PARTS * S3_MAX_PART_SIZE_BYTES;
    if object_size > max_object_multipart {
        return Err(StorageError::ConfigError(format!(
            "Object size {} exceeds maximum multipart size ({} parts × 5GB); cannot satisfy multipart constraints",
            object_size, S3_MAX_MULTIPART_PARTS
        )));
    }
    let required_part_size = ((object_size + S3_MAX_MULTIPART_PARTS - 1) / S3_MAX_MULTIPART_PARTS) as usize;
    let part_size = requested_chunk_size
        .max(required_part_size)
        .max(S3_MIN_PART_SIZE_BYTES)
        .min(S3_MAX_PART_SIZE_BYTES as usize);
    Ok(part_size)
}

// Streaming writers wait this long for in-flight parts before cancelling them on abort.
const STREAM_ABORT_DRAIN_TIMEOUT_SECS: u64 = 60;

// Connection timeout settings
const DEFAULT_CONNECT_TIMEOUT: u64 = 60;
const DEFAULT_READ_TIMEOUT: u64 = 60;
const DEFAULT_REQUEST_TIMEOUT: u64 = 600;
const DEFAULT_POOL_IDLE_TIMEOUT: u64 = 30;
const DEFAULT_POOL_CONNECTIONS: usize = 64;

// Retry configuration defaults
// https://docs.rs/object_store/0.12.4/src/object_store/client/retry.rs.html#248
const DEFAULT_RETRY_MAX_RETRIES: usize = 10;
const DEFAULT_RETRY_TIMEOUT: u64 = 180;
const DEFAULT_RETRY_INIT_BACKOFF_MS: u64 = 100;
const DEFAULT_RETRY_MAX_BACKOFF: u64 = 15;
const DEFAULT_RETRY_BACKOFF_BASE: f64 = 2.0;

fn get_timeout_secs(configs: &HashMap<String, ConfigValue>, key: &str, default: u64) -> u64 {
    configs.get(key)
        .map(|val| match val {
            ConfigValue::Number(n) => *n as u64,
            ConfigValue::String(s) => s.parse::<u64>().unwrap_or(default),
            _ => default,
        })
        .unwrap_or(default)
}

fn parse_checksum_algorithm(configs: &HashMap<String, ConfigValue>) -> Result<Option<Checksum>, StorageError> {
    match configs.get("checksum_algorithm") {
        None => Ok(None),
        Some(ConfigValue::String(s)) => Checksum::from_str(s).map(Some).map_err(|_| {
            StorageError::ConfigError(format!(
                "Unsupported rust_client checksum_algorithm '{}'. object_store currently supports: 'sha256'.",
                s
            ))
        }),
        Some(other) => Err(StorageError::ConfigError(format!(
            "rust_client checksum_algorithm must be a string, got {}.",
            other.to_string()
        ))),
    }
}

fn get_retry_config(retry_config: Option<&RustRetryConfig>) -> RetryConfig {
    if let Some(rust_retry_config) = retry_config {
        let backoff_config = BackoffConfig {
            init_backoff: Duration::from_millis(rust_retry_config.init_backoff_ms),
            max_backoff: Duration::from_secs(rust_retry_config.max_backoff),
            base: rust_retry_config.backoff_multiplier,
        };

        RetryConfig {
            backoff: backoff_config,
            max_retries: rust_retry_config.attempts,
            retry_timeout: Duration::from_secs(rust_retry_config.timeout),
        }
    } else {
        // Use defaults if no retry config provided
        let backoff_config = BackoffConfig {
            init_backoff: Duration::from_millis(DEFAULT_RETRY_INIT_BACKOFF_MS),
            max_backoff: Duration::from_secs(DEFAULT_RETRY_MAX_BACKOFF),
            base: DEFAULT_RETRY_BACKOFF_BASE,
        };

        RetryConfig {
            backoff: backoff_config,
            max_retries: DEFAULT_RETRY_MAX_RETRIES,
            retry_timeout: Duration::from_secs(DEFAULT_RETRY_TIMEOUT),
        }
    }
}

fn create_store(
    provider: &str,
    configs: Option<&HashMap<String, ConfigValue>>,
    py_credentials_provider: Option<Py<PyAny>>,
    max_pool_connections: usize,
    retry_config: Option<&RustRetryConfig>,
) -> PyResult<(Arc<dyn ObjectStore>, Arc<dyn PaginatedListStore>)> {
    let (store, paginated_store): (Arc<dyn ObjectStore>, Arc<dyn PaginatedListStore>) = match provider {
        "s3" | "s8k" | "gcs_s3" => {
            let store = build_s3_store(configs, py_credentials_provider, retry_config)?;
            (store.clone(), store)
        }
        "gcs" => {
            let store = build_gcs_store(configs, py_credentials_provider, retry_config)?;
            (store.clone(), store)
        }
        _ => {
            return Err(pyo3::exceptions::PyValueError::new_err(format!(
                "Unsupported provider type: '{}'. Supported providers are: s3, s8k, gcs_s3, gcs",
                provider
            )));
        }
    };

    let limited_store = LimitStore::new(store, max_pool_connections);
    Ok((Arc::new(limited_store), paginated_store))
}

/// Load AWS credentials provider from the default credential chain
fn load_aws_credentials_provider(profile_name_config: Option<&ConfigValue>) -> Result<AwsSdkCredentialsProvider, StorageError> {
    // Load AWS config asynchronously
    let sdk_config = if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.block_on(async {
            let http_client = Builder::new()
                .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring))
                .build_https();
            let mut config_loader = aws_config::defaults(BehaviorVersion::latest())
                .http_client(http_client);
            if let Some(profile_name_val) = profile_name_config {
                config_loader = config_loader.profile_name(profile_name_val.to_string());
            }
            config_loader
                .load()
                .await
        })
    } else {
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| StorageError::ConfigError(format!("Failed to create tokio runtime: {:?}", e)))?;
        rt.block_on(async {
            let http_client = Builder::new()
                .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::Ring))
                .build_https();
            let mut config_loader = aws_config::defaults(BehaviorVersion::latest())
                .http_client(http_client);
            if let Some(profile_name_val) = profile_name_config {
                config_loader = config_loader.profile_name(profile_name_val.to_string());
            }
            config_loader
                .load()
                .await
        })
    };

    let credentials_provider = sdk_config.credentials_provider()
        .ok_or_else(|| StorageError::ConfigError(
            "No AWS credentials provider found in SDK config".to_string()
        ))?;

    Ok(AwsSdkCredentialsProvider::new(credentials_provider))
}

fn parse_path(path: &str) -> Result<Path, StorageError> {
    // Use Path::parse instead of Path::from to avoid double encoding
    Path::parse(path).map_err(|e| StorageError::InvalidPathError(format!("Failed to parse path '{}': {:?}", path, e)))
}

fn upload_attributes(attributes: Option<HashMap<String, String>>) -> Result<Attributes, StorageError> {
    attributes
        .unwrap_or_default()
        .into_iter()
        .map(|(key, value)| {
            HeaderName::from_bytes(format!("x-amz-meta-{key}").as_bytes())
                .map_err(|_| StorageError::ConfigError(format!("Invalid metadata key: {key:?}")))?;
            if HeaderValue::from_str(&value).is_err() {
                return Err(StorageError::ConfigError(format!(
                    "Invalid metadata value for key {key:?}: cannot be used as an HTTP header"
                )));
            }
            Ok((Attribute::Metadata(key.into()), AttributeValue::from(value)))
        })
        .collect()
}

fn build_s3_store<'a>(
    configs: Option<&'a HashMap<String, ConfigValue>>,
    py_credentials_provider: Option<Py<PyAny>>,
    retry_config: Option<&RustRetryConfig>,
) -> PyResult<Arc<AmazonS3>> {
    // TODO: Add support for other configuration fields of AmazonS3Builder, full list here:
    // https://docs.rs/object_store/latest/src/object_store/aws/builder.rs.html#123
    let mut builder = AmazonS3Builder::new().with_http_connector(metadata::MetadataConnector);

    let configs = configs.ok_or_else(|| {
        StorageError::ConfigError("Configuration dictionary is required for S3 provider.".to_string())
    })?;

    if let Some(py_creds_provider) = py_credentials_provider {
        let aws_provider = AwsCredentialsProvider::new(py_creds_provider, None);
        builder = builder.with_credentials(Arc::new(aws_provider));
    } else {
        // Use AWS SDK default credential chain
        let aws_provider = load_aws_credentials_provider(configs.get("profile_name"))?;
        builder = builder.with_credentials(Arc::new(aws_provider));
    }

    if let Some(bucket_val) = configs.get("bucket") {
        builder = builder.with_bucket_name(bucket_val.to_string());
    }

    if let Some(region_val) = configs.get("region_name") {
        builder = builder.with_region(region_val.to_string());
    }

    if let Some(endpoint_val) = configs.get("endpoint_url") {
        builder = builder.with_endpoint(endpoint_val.to_string());
    }

    if let Some(skip_signature) = configs.get("skip_signature") {
        match skip_signature {
            ConfigValue::Boolean(b) => {
                if *b {
                    builder = builder.with_skip_signature(true);
                }
            }
            ConfigValue::String(s) => {
                if s.parse::<bool>().unwrap_or(false) {
                    builder = builder.with_skip_signature(true);
                }
            }
            _ => {}
        }
    }

    // Configure retry
    let retry_cfg = get_retry_config(retry_config);
    builder = builder.with_retry(retry_cfg);

    // Configure upload-only object integrity checksum.
    if let Some(checksum) = parse_checksum_algorithm(configs)? {
        builder = builder.with_checksum_algorithm(checksum);
    }

    // Configure client options
    let mut client_options = ClientOptions::new();

    let connect_timeout_secs = get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT);
    client_options = client_options.with_connect_timeout(std::time::Duration::from_secs(connect_timeout_secs));

    let read_timeout_secs = get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT);
    client_options = client_options.with_read_timeout(Duration::from_secs(read_timeout_secs));
    client_options = client_options.with_timeout(Duration::from_secs(DEFAULT_REQUEST_TIMEOUT));

    if let Some(allow_http_val) = configs.get("allow_http") {
        match allow_http_val {
            ConfigValue::Boolean(b) => {
                if *b {
                    client_options = client_options.with_allow_http(true);
                }
            }
            ConfigValue::String(s) => {
                if s.parse::<bool>().unwrap_or(false) {
                    client_options = client_options.with_allow_http(true);
                }
            }
            _ => {}
        }
    }

    client_options = client_options.with_pool_idle_timeout(std::time::Duration::from_secs(DEFAULT_POOL_IDLE_TIMEOUT));

    builder = builder.with_client_options(client_options);

    let store = builder.build().map_err(StorageError::from)?;

    Ok(Arc::new(store))
}

fn build_gcs_store<'a>(
    configs: Option<&'a HashMap<String, ConfigValue>>,
    py_credentials_provider: Option<Py<PyAny>>,
    retry_config: Option<&RustRetryConfig>,
) -> PyResult<Arc<GoogleCloudStorage>> {
    let mut builder = GoogleCloudStorageBuilder::new();

    let configs = configs.ok_or_else(|| {
        StorageError::ConfigError("Configuration dictionary is required for GCS provider.".to_string())
    })?;

    if let Some(py_creds_provider) = py_credentials_provider {
        let gcp_provider = GcpCredentialsProvider::new(py_creds_provider, None);
        builder = builder.with_credentials(Arc::new(gcp_provider));
    }

    if let Some(bucket_val) = configs.get("bucket") {
        builder = builder.with_bucket_name(bucket_val.to_string());
    }

    if let Some(service_account) = configs.get("service_account_key") {
        builder = builder.with_service_account_key(service_account.to_string());
    }

    if let Some(service_account_path) = configs.get("service_account_path") {
        builder = builder.with_service_account_path(service_account_path.to_string());
    }

    if let Some(application_credentials) = configs.get("application_credentials") {
        builder = builder.with_application_credentials(application_credentials.to_string());
    }

    if let Some(skip_signature) = configs.get("skip_signature") {
        match skip_signature {
            ConfigValue::Boolean(b) => {
                if *b {
                    builder = builder.with_skip_signature(true);
                }
            }
            ConfigValue::String(s) => {
                if s.parse::<bool>().unwrap_or(false) {
                    builder = builder.with_skip_signature(true);
                }
            }
            _ => {}
        }
    }

    if let Some(proxy_url) = configs.get("proxy_url") {
        builder = builder.with_proxy_url(proxy_url.to_string());
    }

    if let Some(proxy_ca_certificate) = configs.get("proxy_ca_certificate") {
        builder = builder.with_proxy_ca_certificate(proxy_ca_certificate.to_string());
    }

    if let Some(proxy_excludes) = configs.get("proxy_excludes") {
        builder = builder.with_proxy_excludes(proxy_excludes.to_string());
    }

    if let Some(url) = configs.get("url") {
        builder = builder.with_url(url.to_string());
    }

    // Configure retry
    let retry_cfg = get_retry_config(retry_config);
    builder = builder.with_retry(retry_cfg);

    // Configure client options
    let mut client_options = ClientOptions::new();

    let connect_timeout_secs = get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT);
    client_options = client_options.with_connect_timeout(std::time::Duration::from_secs(connect_timeout_secs));

    let read_timeout_secs = get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT);
    client_options = client_options.with_read_timeout(Duration::from_secs(read_timeout_secs));
    client_options = client_options.with_timeout(Duration::from_secs(DEFAULT_REQUEST_TIMEOUT));

    client_options = client_options.with_pool_idle_timeout(std::time::Duration::from_secs(DEFAULT_POOL_IDLE_TIMEOUT));

    builder = builder.with_client_options(client_options);

    let store = builder.build().map_err(StorageError::from)?;

    Ok(Arc::new(store))
}

#[derive(Clone)]
enum ConfigValue {
    String(String),
    Number(i64),
    Boolean(bool),
}

impl ConfigValue {
    fn to_string(&self) -> String {
        match self {
            ConfigValue::String(s) => s.clone(),
            ConfigValue::Number(n) => n.to_string(),
            ConfigValue::Boolean(b) => b.to_string(),
        }
    }
}

#[pyclass]
pub struct RustClient {
    store: Arc<dyn ObjectStore>,
    paginated_store: Arc<dyn PaginatedListStore>,
    listing_semaphore: Arc<Semaphore>,
    max_concurrency: usize,
    multipart_chunksize: usize,
}

#[pymethods]
impl RustClient {
    #[staticmethod]
    fn supports_path(path: &str) -> bool {
        Path::parse(path).is_ok_and(|parsed| parsed.as_ref() == path)
    }

    #[new]
    #[pyo3(signature = (provider="s3", configs=None, credentials_provider=None, retry=None))]
    fn new(
        provider: &str,
        configs: Option<&Bound<'_, PyDict>>,
        credentials_provider: Option<Py<PyAny>>,
        retry: Option<RustRetryConfig>,
    ) -> PyResult<Self> {
        let provider = provider.to_lowercase();

        // Convert Python Dict to Rust HashMap<String, ConfigValue>
        let mut configs_map = HashMap::new();
        let mut max_concurrency = DEFAULT_MAX_CONCURRENCY;
        let mut max_pool_connections = DEFAULT_POOL_CONNECTIONS;
        let mut multipart_chunksize = DEFAULT_MULTIPART_CHUNKSIZE;

        if let Some(configs_dict) = configs {
            for (key, value) in configs_dict.iter() {
                let key_str = key.extract::<String>()?;

                // Convert Python values to ConfigValue
                Python::attach(|_py| {
                    if key_str == "max_concurrency" {
                        if let Ok(int_val) = value.extract::<i64>() {
                            max_concurrency = int_val as usize;
                        }
                    } else if key_str == "max_pool_connections" {
                        if let Ok(int_val) = value.extract::<i64>() {
                            max_pool_connections = int_val as usize;
                        }
                    } else if key_str == "multipart_chunksize" {
                        if let Ok(int_val) = value.extract::<i64>() {
                            multipart_chunksize = int_val as usize;
                        }
                    } else {
                        if let Ok(bool_val) = value.extract::<bool>() {
                            configs_map.insert(key_str.clone(), ConfigValue::Boolean(bool_val));
                        } else if let Ok(int_val) = value.extract::<i64>() {
                            configs_map.insert(key_str.clone(), ConfigValue::Number(int_val));
                        } else {
                            // Fallback: try to convert to string
                            if let Ok(str_val) = value.extract::<String>() {
                                configs_map.insert(key_str.clone(), ConfigValue::String(str_val));
                            }
                        }
                    }
                    Ok::<(), PyErr>(())
                })?;
            }
        }

        let (store, paginated_store) = create_store(
            &provider,
            Some(&configs_map),
            credentials_provider,
            max_pool_connections,
            retry.as_ref(),
        )?;

        Ok(Self {
            store,
            paginated_store,
            listing_semaphore: Arc::new(Semaphore::new(max_pool_connections)),
            max_concurrency,
            multipart_chunksize,
        })
    }

    #[pyo3(signature = (path, data, attributes=None))]
    fn put<'p>(
        &self,
        py: Python<'p>,
        path: &str,
        data: PyBytes,
        attributes: Option<HashMap<String, String>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let path = parse_path(path)?;
        let data_bytes = data.into_inner();
        let bytes_written = data_bytes.len() as u64;
        let payload = PutPayload::from_bytes(data_bytes);
        let attributes = upload_attributes(attributes)?;

        future_into_py(py, async move {
            store
                .put_opts(&path, payload, attributes.into())
                .await
                .map_err(StorageError::from)?;
            Ok(bytes_written)
        })
    }

    #[pyo3(signature = (path, range=None))]
    fn get<'p>(
        &self,
        py: Python<'p>,
        path: &str,
        range: Option<ByteRangeLike>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let path = parse_path(path)?;

        if let Some(byte_range) = range {
            future_into_py(py, async move {
                let start = byte_range.offset;
                let length = byte_range.size;
                let result = store
                    .get_range(&path, start..start + length)
                    .await
                    .map_err(StorageError::from)?;
                Ok(PyBytes::new(result))
            })
        } else {
            future_into_py(py, async move {
                let result = store.get(&path).await.map_err(StorageError::from)?;
                let data = result.bytes().await.map_err(StorageError::from)?;
                Ok(PyBytes::new(data))
            })
        }
    }

    fn head<'p>(&self, py: Python<'p>, path: &str) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let path = parse_path(path)?;
        future_into_py(py, async move {
            let result = store.get_opts(&path, object_store::GetOptions::default().with_head(true))
                .await.map_err(StorageError::from)?;
            metadata::from_head(result).map_err(PyErr::from)
        })
    }

    fn is_dir<'p>(&self, py: Python<'p>, path: &str) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.paginated_store);
        let semaphore = Arc::clone(&self.listing_semaphore);
        let path = parse_path(path)?;
        let prefix = if path.as_ref().is_empty() { String::new() } else { format!("{path}/") };
        future_into_py(py, async move {
            let _permit = semaphore.acquire().await.unwrap();
            let options = PaginatedListOptions {
                delimiter: Some("/".into()),
                max_keys: Some(1),
                ..Default::default()
            };
            let page = store.list_paginated(Some(&prefix), options).await.map_err(|error| {
                match error {
                    object_store::Error::InvalidPath { source } => StorageError::InvalidPathError(source.to_string()),
                    error => StorageError::from(error),
                }
            })?;
            Ok(!page.result.objects.is_empty() || !page.result.common_prefixes.is_empty())
        })
    }

    #[pyo3(signature = (local_path, remote_path, attributes=None))]
    fn upload<'p>(
        &self,
        py: Python<'p>,
        local_path: &str,
        remote_path: &str,
        attributes: Option<HashMap<String, String>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let local_path = local_path.to_string();
        let remote_path = parse_path(remote_path)?;
        let attributes = upload_attributes(attributes)?;

        future_into_py(py, async move {
            let data = fs::read(local_path).await.map_err(StorageError::from)?;
            let bytes_uploaded = data.len() as u64;
            store
                .put_opts(&remote_path, data.into(), attributes.into())
                .await
                .map_err(StorageError::from)?;
            Ok(bytes_uploaded)
        })
    }

    #[pyo3(signature = (remote_path, local_path))]
    fn download<'p>(
        &self,
        py: Python<'p>,
        remote_path: &str,
        local_path: &str,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let remote_path = parse_path(remote_path)?;
        let local_path = local_path.to_string();

        future_into_py(py, async move {
            let result = store.get(&remote_path).await.map_err(StorageError::from)?;
            let data = result.bytes().await.map_err(StorageError::from)?;
            let bytes_downloaded = data.len() as u64;
            fs::write(&local_path, data)
                .await
                .map_err(StorageError::from)?;
            Ok(bytes_downloaded)
        })
    }

    #[pyo3(signature = (local_path, remote_path, multipart_chunksize=None, max_concurrency=None, attributes=None))]
    fn upload_multipart_from_file<'p>(
        &self,
        py: Python<'p>,
        local_path: &str,
        remote_path: &str,
        multipart_chunksize: Option<usize>,
        max_concurrency: Option<usize>,
        attributes: Option<HashMap<String, String>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let local_path = local_path.to_string();
        let remote_path = parse_path(remote_path)?;
        let chunksize = multipart_chunksize.unwrap_or(self.multipart_chunksize);
        let concurrency = max_concurrency.unwrap_or(self.max_concurrency);
        let attributes = upload_attributes(attributes)?;

        future_into_py(py, async move {
            let mut file = tokio::fs::File::open(local_path).await.map_err(StorageError::from)?;
            let file_size = file.metadata().await.map_err(StorageError::from)?.len();
            let chunksize = multipart_safe_chunk_size(file_size, chunksize)?;
            let upload = store
                .put_multipart_opts(&remote_path, attributes.into())
                .await
                .map_err(StorageError::from)?;
            let mut writer = WriteMultipart::new_with_chunk_size(upload, chunksize);

            let mut buffer = vec![0u8; chunksize];
            loop {
                let n = file.read(&mut buffer).await.map_err(StorageError::from)?;
                if n == 0 {
                    break;
                }
                writer.wait_for_capacity(concurrency).await.map_err(StorageError::from)?;
                writer.write(&buffer[..n]);
            }

            writer.finish().await.map_err(StorageError::from)?;

            Ok(file_size)
        })
    }

    #[pyo3(signature = (remote_path, data, multipart_chunksize=None, max_concurrency=None, attributes=None))]
    fn upload_multipart_from_bytes<'p>(
        &self,
        py: Python<'p>,
        remote_path: &str,
        data: PyBytes,
        multipart_chunksize: Option<usize>,
        max_concurrency: Option<usize>,
        attributes: Option<HashMap<String, String>>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let remote_path = parse_path(remote_path)?;
        let data_bytes = data.into_inner();
        let bytes_uploaded = data_bytes.len() as u64;
        let chunksize = multipart_chunksize.unwrap_or(self.multipart_chunksize);
        let concurrency = max_concurrency.unwrap_or(self.max_concurrency);
        let attributes = upload_attributes(attributes)?;

        future_into_py(py, async move {
            if data_bytes.len() <= chunksize {
                let payload = PutPayload::from_bytes(data_bytes);
                store
                    .put_opts(&remote_path, payload, attributes.into())
                    .await
                    .map_err(StorageError::from)?;
                return Ok(bytes_uploaded);
            }

            let chunksize = multipart_safe_chunk_size(data_bytes.len() as u64, chunksize)?;
            let upload = store
                .put_multipart_opts(&remote_path, attributes.into())
                .await
                .map_err(StorageError::from)?;
            let mut writer = WriteMultipart::new_with_chunk_size(upload, chunksize);

            let mut offset = 0;
            while offset < data_bytes.len() {
                let end = std::cmp::min(offset + chunksize, data_bytes.len());
                let chunk = &data_bytes[offset..end];

                writer.wait_for_capacity(concurrency).await.map_err(StorageError::from)?;
                writer.write(chunk);

                offset = end;
            }

            writer.finish().await.map_err(StorageError::from)?;

            Ok(bytes_uploaded)
        })
    }

    #[pyo3(signature = (remote_path, part_size=None, max_inflight_parts=None, max_object_size=None, attributes=None))]
    fn open_streaming_writer(
        &self,
        remote_path: &str,
        part_size: Option<usize>,
        max_inflight_parts: Option<usize>,
        max_object_size: Option<u64>,
        attributes: Option<HashMap<String, String>>,
    ) -> PyResult<StreamingWriter> {
        let path = parse_path(remote_path)?;
        let requested = part_size.unwrap_or(self.multipart_chunksize);
        if requested < S3_MIN_PART_SIZE_BYTES || requested as u64 > S3_MAX_PART_SIZE_BYTES {
            return Err(StorageError::ConfigError(format!(
                "part_size must be between {} and {} bytes, got {}",
                S3_MIN_PART_SIZE_BYTES, S3_MAX_PART_SIZE_BYTES, requested
            ))
            .into());
        }
        let part_size = match max_object_size {
            Some(size) => multipart_safe_chunk_size(size, requested)?,
            None => requested,
        };
        // An inherited max_concurrency can be any parsed value (a negative one wraps), so bound it as well.
        let max_inflight_parts = max_inflight_parts.unwrap_or(self.max_concurrency);
        if max_inflight_parts == 0 || max_inflight_parts as u64 > S3_MAX_MULTIPART_PARTS {
            return Err(StorageError::ConfigError(format!(
                "max_inflight_parts must be between 1 and {S3_MAX_MULTIPART_PARTS}, got {max_inflight_parts}"
            ))
            .into());
        }
        let target = StoreTarget {
            store: Arc::clone(&self.store),
            path,
            attributes: upload_attributes(attributes)?,
        };
        let config = StreamConfig {
            part_size,
            max_inflight_parts,
            max_parts: S3_MAX_MULTIPART_PARTS,
            abort_drain_timeout: Duration::from_secs(STREAM_ABORT_DRAIN_TIMEOUT_SECS),
        };
        Ok(StreamingWriter {
            core: Mutex::new(Some(StreamCore::new(Arc::new(target), config))),
            pid: std::process::id(),
        })
    }

    #[pyo3(signature = (remote_path, local_path, multipart_chunksize=None, max_concurrency=None))]
    fn download_multipart_to_file<'p>(
        &self,
        py: Python<'p>,
        remote_path: &str,
        local_path: &str,
        multipart_chunksize: Option<usize>,
        max_concurrency: Option<usize>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let remote_path = parse_path(remote_path)?;
        let local_path = local_path.to_string();
        let chunksize = multipart_chunksize.unwrap_or(self.multipart_chunksize);
        let concurrency = max_concurrency.unwrap_or(self.max_concurrency);

        future_into_py(py, async move {
            download::download(store, remote_path, local_path, chunksize, concurrency)
                .await
                .map_err(PyErr::from)
        })
    }

    #[pyo3(signature = (remote_path, range=None, multipart_chunksize=None, max_concurrency=None))]
    fn download_multipart_to_bytes<'p>(
        &self,
        py: Python<'p>,
        remote_path: &str,
        range: Option<ByteRangeLike>,
        multipart_chunksize: Option<usize>,
        max_concurrency: Option<usize>,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);
        let remote_path = parse_path(remote_path)?;
        let chunksize = multipart_chunksize.unwrap_or(self.multipart_chunksize);
        let concurrency = max_concurrency.unwrap_or(self.max_concurrency);

        future_into_py(py, async move {
            let (start_offset, total_size) = if let Some(byte_range) = range {
                // Range read - no HEAD request needed, we know the exact range
                (byte_range.offset, byte_range.size)
            } else {
                // Full file download - need HEAD request to get total size for chunking
                let result = store.head(&remote_path).await.map_err(StorageError::from)?;
                (0, result.size)
            };

            // Zero-byte objects (or empty ranges) have nothing to fetch; return before the
            // inclusive end offset below would underflow.
            if total_size == 0 {
                return Ok(PyBytes::new(bytes::Bytes::new()));
            }
            // `offset + size` must stay representable (the exclusive end `end_offset + 1` is used below).
            let end_offset = start_offset
                .checked_add(total_size)
                .filter(|end| *end < u64::MAX)
                .map(|end| end - 1)
                .ok_or_else(|| {
                    StorageError::ObjectStoreError(format!(
                        "Invalid byte range: offset {} + size {} overflows",
                        start_offset, total_size
                    ))
                })?;

            if total_size <= chunksize as u64 {
                let range = start_offset..end_offset + 1;
                let result = store.get_range(&remote_path, range).await.map_err(StorageError::from)?;
                return Ok(PyBytes::new(result));
            }

            let num_chunks = (total_size + chunksize as u64 - 1) / chunksize as u64;
            let mut chunks = Vec::with_capacity(num_chunks as usize);

            for i in 0..num_chunks {
                let chunk_start = start_offset + i * chunksize as u64;
                let chunk_end = std::cmp::min(chunk_start + chunksize as u64 - 1, end_offset);
                chunks.push((chunk_start, chunk_end));
            }

            let semaphore = Arc::new(Semaphore::new(concurrency));
            let mut tasks = Vec::with_capacity(chunks.len());

            for (chunk_start, chunk_end) in chunks {
                let permit = semaphore.clone().acquire_owned().await.unwrap();
                let store = Arc::clone(&store);
                let remote_path = remote_path.clone();

                tasks.push(tokio::task::spawn(async move {
                    let range = chunk_start..chunk_end + 1;
                    let result = store.get_range(&remote_path, range).await.map_err(StorageError::from)?;
                    drop(permit);
                    Ok::<bytes::Bytes, StorageError>(result)
                }));
            }

            let mut segments = Vec::with_capacity(tasks.len());
            for task in tasks {
                let data = task.await.map_err(|e| StorageError::ObjectStoreError(format!("Failed to join multipart download task: {:?}", e)))??;
                segments.push(data);
            }

            let final_data = segments.concat();

            Ok(PyBytes::new(final_data.into()))
        })
    }

    #[pyo3(signature = (prefixes, limit=None, suffix=None, max_depth=None, max_concurrency=DEFAULT_POOL_CONNECTIONS))]
    fn list_recursive<'p>(
        &self,
        py: Python<'p>,
        prefixes: Vec<String>,
        limit: Option<usize>,
        suffix: Option<String>,
        max_depth: Option<usize>,
        max_concurrency: usize,
    ) -> PyResult<Bound<'p, PyAny>> {
        let store = Arc::clone(&self.store);

        future_into_py(py, async move {
            async fn list_single_directory(
                store: Arc<dyn ObjectStore>,
                prefix: Path,
                limit: Option<usize>,
                suffix: Option<&str>,
                depth: usize,
            ) -> Result<(Vec<ObjectMeta>, Vec<Path>, usize), StorageError> {
                let mut objects = Vec::new();
                let mut directories = Vec::new();

                let list_result = store
                    .list_with_delimiter(Some(&prefix))
                    .await
                    .map_err(StorageError::from)?;

                for entry in list_result.objects {
                    if limit.is_some_and(|x| objects.len() >= x) {
                        break;
                    }

                    if let Some(suffix_filter) = suffix {
                        if !entry.location.to_string().ends_with(suffix_filter) {
                            continue;
                        }
                    }

                    objects.push(entry);
                }

                for common_prefix in list_result.common_prefixes {
                    directories.push(common_prefix);
                }

                Ok((objects, directories, depth))
            }

            let mut dirs_to_visit = VecDeque::new();
            for prefix in prefixes {
                let path = parse_path(&prefix)?;
                dirs_to_visit.push_back((path, 0));
            }

            let mut total_found: usize = 0;
            let mut all_objects: Vec<ObjectMetadata> = Vec::new();
            let mut all_directories: Vec<ObjectMetadata> = Vec::new();
            let mut join_set = JoinSet::new();

            while !dirs_to_visit.is_empty() || !join_set.is_empty() {
                if !join_set.is_empty() {
                    let result: Result<(Vec<ObjectMeta>, Vec<Path>, usize), StorageError> = join_set
                        .join_next()
                        .await
                        .unwrap()
                        .map_err(|e| StorageError::ObjectStoreError(format!("Failed to join list task: {:?}", e)))?;
                    let (objects, directories, depth) = result?;

                    for directory in &directories {
                        if max_depth.map_or(true, |max_d| depth < max_d) {
                            dirs_to_visit.push_back((directory.clone(), depth + 1));
                        }
                    }

                    for obj in objects {
                        let metadata = ObjectMetadata::new(
                            obj.location.to_string(),
                            obj.size,
                            obj.last_modified.to_rfc3339(),
                            "file".to_string(),
                            obj.e_tag.clone(),
                        );
                        all_objects.push(metadata);
                    }

                    for path in directories {
                        let metadata = ObjectMetadata::new(
                            path.to_string(),
                            0,
                            DateTime::<Utc>::from_timestamp(0, 0).unwrap().to_rfc3339(),
                            "directory".to_string(),
                            None,
                        );
                        all_directories.push(metadata);
                    }

                    total_found = all_objects.len();

                    if limit.is_some_and(|x| total_found >= x) {
                        break;
                    }
                }

                while !dirs_to_visit.is_empty() && join_set.len() < max_concurrency {
                    let (prefix, depth) = dirs_to_visit.pop_front().unwrap();

                    if max_depth.is_some_and(|x| depth >= x) {
                        continue;
                    }

                    let store_clone = Arc::clone(&store);
                    let suffix_clone = suffix.clone();
                    let remaining_limit = limit.map(|x| x - total_found);

                    join_set.spawn(async move {
                        list_single_directory(
                            store_clone,
                            prefix,
                            remaining_limit,
                            suffix_clone.as_deref(),
                            depth,
                        )
                        .await
                    });
                }
            }

            all_objects.sort_by(|a, b| a.key.cmp(&b.key));
            all_directories.sort_by(|a, b| a.key.cmp(&b.key));

            if let Some(limit_val) = limit {
                all_objects.truncate(limit_val);
            }

            Ok(ListResult::new(all_objects, all_directories))
        })
    }
}

impl From<StreamError> for PyErr {
    fn from(err: StreamError) -> PyErr {
        match err {
            StreamError::Closed | StreamError::Limit(_) => pyo3::exceptions::PyValueError::new_err(err.to_string()),
            StreamError::Store(err) => StorageError::from(err).into(),
            StreamError::Failed(_) | StreamError::AmbiguousCompletion(_) => {
                pyo3::exceptions::PyRuntimeError::new_err(err.to_string())
            }
        }
    }
}

/// Forward-only writer that streams one object through a bounded multipart upload.
#[pyclass(module = "multistorageclient_rust")]
pub struct StreamingWriter {
    core: Mutex<Option<StreamCore>>,
    pid: u32,
}

impl StreamingWriter {
    fn lock(&self) -> PyResult<MutexGuard<'_, Option<StreamCore>>> {
        if std::process::id() != self.pid {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(format!(
                "StreamingWriter was created in process {} and cannot be used in process {}",
                self.pid,
                std::process::id()
            )));
        }
        match self.core.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::Poisoned(poisoned)) => Ok(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => Err(pyo3::exceptions::PyRuntimeError::new_err(
                "StreamingWriter does not support concurrent calls",
            )),
        }
    }

    fn run<T, F>(&self, py: Python<'_>, f: F) -> PyResult<T>
    where
        T: Send,
        F: for<'a> FnOnce(&'a mut StreamCore) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, StreamError>> + Send + 'a>>
            + Send,
    {
        let mut guard = self.lock()?;
        let core = guard.as_mut().ok_or(StreamError::Closed)?;
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        Ok(py.detach(|| runtime.block_on(f(core)))?)
    }
}

#[pymethods]
impl StreamingWriter {
    /// Copy ``data`` into the stream, blocking while the in-flight part budget is full.
    fn write(&self, py: Python<'_>, data: PyBuffer<u8>) -> PyResult<usize> {
        if !data.is_c_contiguous() {
            return Err(pyo3::exceptions::PyValueError::new_err("StreamingWriter.write requires a C-contiguous buffer"));
        }
        let ptr = data.buf_ptr() as *const u8;
        let len = data.len_bytes();
        let mut guard = self.lock()?;
        let core = guard.as_mut().ok_or(StreamError::Closed)?;
        // Raise the sticky failure even for an empty write.
        core.check_open()?;
        let runtime = pyo3_async_runtimes::tokio::get_runtime();
        // Reject a write that crosses the part limit before uploading any of its parts.
        if let Err(err) = core.check_limit(len) {
            return Err(py.detach(|| runtime.block_on(core.fail(err))).into());
        }
        let mut offset = 0;
        while offset < len {
            // SAFETY: `data` keeps the exporter's buffer alive. The slice is rebuilt per call and dropped before the
            // GIL is released, so no reference outlives `py.detach`; callers must not mutate the buffer during write.
            let rest = unsafe { std::slice::from_raw_parts(ptr.add(offset), len - offset) };
            match core.accept(rest) {
                Ok(n) => offset += n,
                Err(err @ StreamError::Limit(_)) => return Err(py.detach(|| runtime.block_on(core.fail(err))).into()),
                Err(err) => return Err(err.into()),
            }
            if core.part_ready() {
                py.detach(|| runtime.block_on(core.submit_part()))?;
            }
        }
        Ok(len)
    }

    /// Number of bytes accepted so far; raises the stored failure after an upload failed.
    fn tell(&self) -> PyResult<u64> {
        let guard = self.lock()?;
        match guard.as_ref() {
            Some(core) => Ok(core.position()?),
            None => Ok(0),
        }
    }

    /// Raise errors from parts that already finished, without waiting for running parts.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |core| Box::pin(core.flush()))
    }

    /// Wait for all submitted parts. Does not publish the object.
    fn sync(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |core| Box::pin(core.sync()))
    }

    /// Upload the remainder and publish the object.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |core| Box::pin(core.close()))
    }

    /// Cancel in-flight parts and abort the multipart upload without publishing.
    fn abort(&self, py: Python<'_>) -> PyResult<()> {
        self.run(py, |core| Box::pin(core.abort()))
    }

    /// Return stream counters as a dictionary.
    fn stats<'p>(&self, py: Python<'p>) -> PyResult<Bound<'p, PyDict>> {
        let guard = self.lock()?;
        let stats = guard.as_ref().map(StreamCore::stats).unwrap_or_default();
        let dict = PyDict::new(py);
        dict.set_item("accepted_bytes", stats.accepted_bytes)?;
        dict.set_item("submitted_bytes", stats.submitted_bytes)?;
        dict.set_item("completed_bytes", stats.completed_bytes)?;
        dict.set_item("retained_bytes", stats.retained_bytes)?;
        dict.set_item("peak_retained_bytes", stats.peak_retained_bytes)?;
        dict.set_item("parts_submitted", stats.parts_submitted)?;
        dict.set_item("parts_completed", stats.parts_completed)?;
        dict.set_item("inflight_parts", stats.inflight_parts)?;
        dict.set_item("peak_inflight_parts", stats.peak_inflight_parts)?;
        dict.set_item("capacity_wait_ns", stats.capacity_wait_ns)?;
        dict.set_item("first_part_submit_ns", stats.first_part_submit_ns)?;
        dict.set_item("first_part_complete_ns", stats.first_part_complete_ns)?;
        dict.set_item("close_complete_ns", stats.close_complete_ns)?;
        dict.set_item("part_size", stats.part_size)?;
        dict.set_item("max_inflight_parts", stats.max_inflight_parts)?;
        dict.set_item("multipart", stats.multipart)?;
        dict.set_item("completion_attempted", stats.completion_attempted)?;
        dict.set_item("abort_attempted", stats.abort_attempted)?;
        dict.set_item("abort_failed", stats.abort_failed)?;
        dict.set_item("state", stats.state)?;
        Ok(dict)
    }
}

impl Drop for StreamingWriter {
    fn drop(&mut self) {
        let core = match self.core.get_mut() {
            Ok(core) => core.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        let Some(mut core) = core else { return };
        if std::process::id() != self.pid {
            // The parent's runtime threads do not exist after fork.
            std::mem::forget(core);
            return;
        }
        if core.is_open() {
            pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
                let _ = core.abort().await;
            });
        }
    }
}

#[pymodule]
fn multistorageclient_rust(_py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<RustClient>()?;
    m.add_class::<StreamingWriter>()?;
    m.add_class::<ObjectMetadata>()?;
    m.add_class::<types::HeadResult>()?;
    m.add_class::<ListResult>()?;
    m.add_class::<RustRetryConfig>()?;
    m.add("RustRetryableError", _py.get_type::<RustRetryableError>())?;
    m.add("RustClientError", _py.get_type::<RustClientError>())?;
    #[cfg(feature = "rdma")]
    cuobj::register(m)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn test_upload_attributes_are_user_metadata() {
        let attributes = upload_attributes(Some(HashMap::from([
            ("project".to_string(), "msc".to_string()),
            ("Content-Type".to_string(), "text/plain".to_string()),
            ("unicode".to_string(), "café".to_string()),
            ("empty".to_string(), String::new()),
        ]))).unwrap();

        assert_eq!(attributes.len(), 4);
        assert_eq!(
            attributes.get(&Attribute::Metadata("project".into())).unwrap().as_ref(),
            "msc"
        );
        assert_eq!(
            attributes.get(&Attribute::Metadata("Content-Type".into())).unwrap().as_ref(),
            "text/plain"
        );
        assert_eq!(
            attributes.get(&Attribute::Metadata("unicode".into())).unwrap().as_ref(),
            "café"
        );
        assert_eq!(attributes.get(&Attribute::Metadata("empty".into())).unwrap().as_ref(), "");
        assert!(attributes.get(&Attribute::ContentType).is_none());
        assert!(upload_attributes(None).unwrap().is_empty());
    }

    #[test]
    fn test_upload_attributes_reject_invalid_headers() {
        for key in ["my key", "a:b", "a/b", "Owner😀"] {
            let error = upload_attributes(Some(HashMap::from([(
                key.to_string(),
                "value".to_string(),
            )])))
            .unwrap_err();
            assert!(matches!(error, StorageError::ConfigError(_)));
        }

        for value in ["line\nfeed", "carriage\rreturn"] {
            let error = upload_attributes(Some(HashMap::from([(
                "key".to_string(),
                value.to_string(),
            )])))
            .unwrap_err();
            assert!(matches!(error, StorageError::ConfigError(_)));
        }
    }

    #[test]
    fn test_error_chain_with_connection_reset() {
        // Test the exact error pattern from production
        let connection_error = io::Error::new(io::ErrorKind::ConnectionReset, "Connection reset by peer (os error 104)");
        let generic_error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(connection_error),
        };

        let chain = format_error_chain(&generic_error);

        // Should contain the root cause
        assert!(chain.contains("Connection reset by peer (os error 104)"));
        // Should be formatted as a chain
        assert!(chain.contains(" -> "));

        // Test that it gets classified as retryable when it contains the HTTP error pattern
        let http_error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(io::Error::new(io::ErrorKind::ConnectionReset, "HTTP error: error sending request")),
        };

        let storage_error = StorageError::from(http_error);
        match storage_error {
            StorageError::RetryExhaustedError(msg) => {
                assert!(msg.contains("HTTP error: error sending request"));
                assert!(msg.contains(" -> "));
            }
            _ => panic!("Expected RetryExhaustedError for HTTP error pattern"),
        }
    }

    #[test]
    fn test_missing_etag_is_retryable() {
        let error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(io::Error::other("ETag Header missing from response")),
        };
        let expected = format_error_chain(&error);
        assert!(matches!(
            StorageError::from(error),
            StorageError::RetryExhaustedError(message) if message == expected
        ));

        let error = object_store::Error::Generic {
            store: "S3",
            source: Box::new(io::Error::other("ETag Header invalid")),
        };
        assert!(matches!(
            StorageError::from(error),
            StorageError::ObjectStoreError(_)
        ));
    }

    #[test]
    fn test_get_timeout_secs() {
        let mut configs = HashMap::new();

        // Test with Number values
        configs.insert("read_timeout".to_string(), ConfigValue::Number(600));
        configs.insert("connect_timeout".to_string(), ConfigValue::Number(120));
        assert_eq!(get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT), 600);
        assert_eq!(get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT), 120);

        // Test with String values
        configs.insert("read_timeout".to_string(), ConfigValue::String("300".to_string()));
        configs.insert("connect_timeout".to_string(), ConfigValue::String("90".to_string()));
        assert_eq!(get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT), 300);
        assert_eq!(get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT), 90);

        // Test with invalid String values (should use defaults)
        configs.insert("read_timeout".to_string(), ConfigValue::String("invalid".to_string()));
        configs.insert("connect_timeout".to_string(), ConfigValue::String("bad".to_string()));
        assert_eq!(get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT), DEFAULT_READ_TIMEOUT);
        assert_eq!(get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT);

        // Test without values (should use defaults)
        configs.clear();
        assert_eq!(get_timeout_secs(&configs, "read_timeout", DEFAULT_READ_TIMEOUT), DEFAULT_READ_TIMEOUT);
        assert_eq!(get_timeout_secs(&configs, "connect_timeout", DEFAULT_CONNECT_TIMEOUT), DEFAULT_CONNECT_TIMEOUT);
    }

    #[test]
    fn test_multipart_safe_chunk_size() {
        let min_part = 5 * 1024 * 1024;
        let chunk_32_mb = 32 * 1024 * 1024;

        // Enforces minimum part size (5 MB) when object or requested chunk is small.
        assert_eq!(multipart_safe_chunk_size(100, 1024).unwrap(), min_part);
        assert_eq!(multipart_safe_chunk_size(10 * 1024 * 1024, 1024).unwrap(), min_part);

        // Uses required part size for large objects when requested would exceed 10k parts; yields exactly 10k parts.
        for (object_gb, requested) in [(50u64, 1024usize), (527, chunk_32_mb)] {
            let size = object_gb * 1024 * 1024 * 1024;
            let safe = multipart_safe_chunk_size(size, requested).unwrap();
            let required = ((size + 9999) / 10_000) as usize;
            assert!(required >= min_part);
            assert_eq!(safe, required);
            assert_eq!((size + safe as u64 - 1) / safe as u64, 10_000);
        }

        // Keeps requested chunk size when it already keeps parts <= 10k.
        assert_eq!(
            multipart_safe_chunk_size(100 * 1024 * 1024 * 1024, chunk_32_mb).unwrap(),
            chunk_32_mb
        );
        assert!(multipart_safe_chunk_size(60 * 1024 * 1024 * 1024, chunk_32_mb).is_ok());

        // Fails when object exceeds max multipart size (10k parts × 5 GB = 50 TB).
        let over_max = 10_001 * (5 * 1024 * 1024 * 1024u64);
        assert!(multipart_safe_chunk_size(over_max, 5 * 1024 * 1024 * 1024).is_err());
    }

    #[test]
    fn test_parse_path() {
        // Test URL-encoded path (from actual bucket)
        // Path::parse will keep the encoded format without double-encoding
        let encoded = "00000000/%28sici%291096-8628%2819960122%2961%3A3%3C293%3A%3Aaid-ajmg17%3E3.0.co%3B2-o.pdf";
        let path = parse_path(encoded).unwrap();
        // Path::parse keeps the encoded format as-is
        assert_eq!(path.to_string(), encoded);

        // Test path without encoding - also works fine
        let plain = "00000000/simple-file.pdf";
        let path = parse_path(plain).unwrap();
        assert_eq!(path.to_string(), "00000000/simple-file.pdf");

        // Test path with special characters (unencoded) - Path::parse handles this
        let with_spaces = "folder/file (with spaces).txt";
        let path = parse_path(with_spaces).unwrap();
        assert_eq!(path.to_string(), "folder/file (with spaces).txt");
    }

    #[test]
    fn test_parse_checksum_algorithm() {
        let mut configs = HashMap::new();

        // Missing key returns None.
        assert_eq!(parse_checksum_algorithm(&configs).unwrap(), None);

        // Accepts the canonical "sha256" form; case-folding is delegated to object_store::aws::Checksum::FromStr.
        configs.insert("checksum_algorithm".to_string(), ConfigValue::String("sha256".to_string()));
        assert_eq!(parse_checksum_algorithm(&configs).unwrap(), Some(Checksum::SHA256));

        // Rejects unsupported algorithm names with a message naming both the bad input and the supported value.
        configs.insert("checksum_algorithm".to_string(), ConfigValue::String("md5".to_string()));
        let err = parse_checksum_algorithm(&configs).unwrap_err();
        match err {
            StorageError::ConfigError(msg) => {
                assert!(msg.contains("md5") && msg.contains("sha256"), "unexpected: {}", msg);
            }
            _ => panic!("Expected ConfigError"),
        }

        // Rejects non-string values so typos in direct RustClient configs don't silently disable integrity.
        for bad in [ConfigValue::Boolean(true), ConfigValue::Number(256)] {
            configs.insert("checksum_algorithm".to_string(), bad);
            let err = parse_checksum_algorithm(&configs).unwrap_err();
            match err {
                StorageError::ConfigError(msg) => {
                    assert!(msg.contains("must be a string"), "unexpected: {}", msg);
                }
                _ => panic!("Expected ConfigError"),
            }
        }
    }

    #[test]
    fn test_get_retry_config() {
        // Test with RustRetryConfig
        let rust_retry_cfg = RustRetryConfig {
            attempts: 5,
            timeout: 120,
            init_backoff_ms: 200,
            max_backoff: 10,
            backoff_multiplier: 1.5,
        };
        let retry_config = get_retry_config(Some(&rust_retry_cfg));
        assert_eq!(retry_config.max_retries, 5);
        assert_eq!(retry_config.retry_timeout, Duration::from_secs(120));
        assert_eq!(retry_config.backoff.init_backoff, Duration::from_millis(200));
        assert_eq!(retry_config.backoff.max_backoff, Duration::from_secs(10));
        assert_eq!(retry_config.backoff.base, 1.5);

        // Test with defaults (no config)
        let retry_config = get_retry_config(None);
        assert_eq!(retry_config.max_retries, DEFAULT_RETRY_MAX_RETRIES);
        assert_eq!(retry_config.retry_timeout, Duration::from_secs(DEFAULT_RETRY_TIMEOUT));
        assert_eq!(retry_config.backoff.init_backoff, Duration::from_millis(DEFAULT_RETRY_INIT_BACKOFF_MS));
        assert_eq!(retry_config.backoff.max_backoff, Duration::from_secs(DEFAULT_RETRY_MAX_BACKOFF));
        assert_eq!(retry_config.backoff.base, DEFAULT_RETRY_BACKOFF_BASE);
    }
}
