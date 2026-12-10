// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

//! Native S3 copy/delete publication evidence exercised over the actual HTTP adapter.
#![cfg(feature = "s3")]

#[path = "common/bundle.rs"]
mod bundle;
#[path = "common/metadata_catalog.rs"]
mod metadata_catalog;

use metadata_catalog::WritableMetadata;
use multi_storage_client::{
    CopyOptions, DeleteOptions, ErrorKind, GetConditions, InfoOptions, ObjectKind, ObjectMetadata,
    ObjectPath, ReadOptions, StorageBackend, StorageClientBuilder, WriteOptions,
    credentials::{
        AwsCredentials, Credentials, CredentialsProvider, FileCredentialsProvider, SecretString,
    },
    provider::s3::{S3Options, S3Provider},
};
use std::fmt::Write as _;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};

#[derive(Debug)]
struct Request {
    method: String,
    target: String,
    headers: BTreeMap<String, String>,
    body: String,
}
struct Response {
    status: u16,
    headers: String,
    body: String,
}
impl Response {
    fn xml(body: impl Into<String>) -> Self {
        Self {
            status: 200,
            headers: String::new(),
            body: body.into(),
        }
    }
    fn head(etag: &str, version: &str, tag: &str) -> Self {
        Self {
            status: 200,
            headers: format!(
                "ETag: {etag}\r\nx-amz-version-id: {version}\r\nx-amz-meta-tag: {tag}\r\nContent-Type: text/plain\r\nLast-Modified: Tue, 06 Oct 2026 12:00:00 GMT\r\n"
            ),
            body: String::new(),
        }
    }
}
struct Server {
    endpoint: String,
    requests: Arc<Mutex<Vec<Request>>>,
    task: JoinHandle<()>,
}
impl Server {
    async fn new(responses: Vec<Response>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let task = tokio::spawn(async move {
            for response in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = read_request(&mut socket).await;
                let head = request.method == "HEAD";
                recorded.lock().unwrap().push(request);
                let length = if head {
                    response.body.len().max(4)
                } else {
                    response.body.len()
                };
                let wire = format!(
                    "HTTP/1.1 {} Test\r\nConnection: close\r\nContent-Length: {length}\r\n{}\r\n{}",
                    response.status,
                    response.headers,
                    if head { "" } else { &response.body }
                );
                socket.write_all(wire.as_bytes()).await.unwrap();
            }
        });
        Self {
            endpoint,
            requests,
            task,
        }
    }
    fn provider(&self) -> S3Provider {
        S3Provider::new(
            S3Options {
                base_path: "bucket/base".into(),
                endpoint_url: Some(self.endpoint.clone()),
                read_timeout_ms: 1000,
                ..Default::default()
            },
            Some(AwsCredentials {
                access_key_id: SecretString::new("test-access"),
                secret_access_key: SecretString::new("test-secret"),
                session_token: None,
                expires_at: None,
            }),
        )
        .unwrap()
    }
    async fn done(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !self.task.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn read_request(socket: &mut TcpStream) -> Request {
    let mut bytes = Vec::new();
    let mut buf = [0; 8192];
    let end = loop {
        if let Some(pos) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
            break pos + 4;
        }
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buf[..n]);
        assert!(bytes.len() < 64 * 1024);
    };
    let head = std::str::from_utf8(&bytes[..end]).unwrap();
    let mut lines = head.lines();
    let mut first = lines.next().unwrap().split_whitespace();
    let method = first.next().unwrap().to_owned();
    let target = first.next().unwrap().to_owned();
    let headers: BTreeMap<_, _> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
        .collect();
    let length = headers
        .get("content-length")
        .map_or(0, |v| v.parse::<usize>().unwrap());
    while bytes.len() - end < length {
        let n = socket.read(&mut buf).await.unwrap();
        assert!(n > 0);
        bytes.extend_from_slice(&buf[..n]);
        assert!(bytes.len() < 4 * 1024 * 1024);
    }
    Request {
        method,
        target,
        headers,
        body: String::from_utf8(bytes[end..end + length].to_vec()).unwrap(),
    }
}
fn key(k: &str) -> ObjectPath {
    ObjectPath::new(k).unwrap()
}

#[tokio::test]
async fn buffered_writes_above_file_threshold_use_one_conditional_put() {
    let server = Server::new(vec![Response {
        status: 200,
        headers: "ETag: \"written\"\r\n".into(),
        body: String::new(),
    }])
    .await;
    let provider = S3Provider::new(
        S3Options {
            base_path: "bucket".into(),
            endpoint_url: Some(server.endpoint.clone()),
            multipart_threshold: 1024 * 1024,
            ..Default::default()
        },
        Some(AwsCredentials {
            access_key_id: SecretString::new("test-access"),
            secret_access_key: SecretString::new("test-secret"),
            session_token: None,
            expires_at: None,
        }),
    )
    .unwrap();
    let client = StorageClientBuilder::from_provider(Arc::new(provider))
        .build()
        .await
        .unwrap();
    let body = bytes::Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
    client
        .write(
            "object",
            body.clone(),
            WriteOptions {
                if_none_match: Some("*".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "PUT");
    assert_eq!(requests[0].target, "/bucket/object");
    assert_eq!(requests[0].headers["if-none-match"], "*");
    assert_eq!(requests[0].body.as_bytes(), body.as_ref());
}

#[tokio::test]
async fn symlinks_encode_profile_relative_target_keys() {
    let cases = [
        ("links/alias", "data/file", "../data/file"),
        ("links/backslash", r"data/file\name", r"../data/file\name"),
        ("links/sibling", "links/file", "file"),
        ("links/to-parent", "links", "."),
        ("links/to-root", "", ".."),
    ];
    let server = Server::new(
        cases
            .iter()
            .map(|_| Response {
                status: 200,
                headers: "ETag: \"link\"\r\n".into(),
                body: String::new(),
            })
            .collect(),
    )
    .await;
    let provider = server.provider();
    for (link, target, _) in cases {
        provider.make_symlink(&key(link), target).await.unwrap();
    }
    server.done().await;
    for target in ["../data", "links/../data", "/data", "bad\0name"] {
        assert_eq!(
            provider
                .make_symlink(&key("links/invalid"), target)
                .await
                .unwrap_err()
                .kind,
            ErrorKind::InvalidPath
        );
    }
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), cases.len());
    for (request, (link, _, stored)) in requests.iter().zip(cases) {
        assert_eq!(request.method, "PUT");
        assert_eq!(request.target, format!("/bucket/base/{link}"));
        assert_eq!(request.headers["x-amz-meta-msc-symlink-target"], stored);
    }
}

#[tokio::test]
async fn native_copy_pins_historical_source_and_returns_response_generation() {
    let server = Server::new(vec![
        Response::head("\"old\"", "v1", "old-tag"),
        Response {
            status: 200,
            headers: "x-amz-version-id: dest-v2\r\n".into(),
            body: "<CopyObjectResult><ETag>&quot;published&quot;</ETag></CopyObjectResult>".into(),
        },
    ])
    .await;
    let provider = server.provider();
    let info = multi_storage_client::SourceVersion {
        scope: provider.backend_fingerprint(),
        value: "version:v1".into(),
    };
    let result = provider
        .copy_object(
            &key("source +%☃"),
            &key("destination"),
            &CopyOptions {
                source_conditions: GetConditions {
                    version: Some(info),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.etag.as_deref(), Some("\"published\""));
    assert_eq!(result.content_length, Some(4));
    assert_eq!(result.source_version.unwrap().value, "version:dest-v2");
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, "HEAD");
    assert!(requests[0].target.contains("versionId=v1"));
    let copy = &requests[1];
    assert_eq!(copy.method, "PUT");
    assert_eq!(copy.headers["x-amz-copy-source-if-match"], "\"old\"");
    assert_eq!(copy.headers["x-amz-metadata-directive"], "COPY");
    assert!(!copy.headers.contains_key("x-amz-meta-tag"));
    assert!(copy.headers["x-amz-copy-source"].contains("versionId=v1"));
    assert!(copy.headers["x-amz-copy-source"].contains("%2B%25"));
    assert!(copy.headers["authorization"].starts_with("AWS4-HMAC-SHA256"));
}

#[tokio::test]
async fn streaming_copy_uses_historical_source_length_and_attributes() {
    let mut source = Response::head("\"old\"", "v1", "old-tag");
    source.body = "old!".into();
    let server = Server::new(vec![
        Response::head("\"old\"", "v1", "old-tag"),
        source,
        Response::head("\"published\"", "dest-v1", "old-tag"),
    ])
    .await;
    let provider = server.provider();
    let version = multi_storage_client::SourceVersion {
        scope: provider.backend_fingerprint(),
        value: "version:v1".into(),
    };
    let client = StorageClientBuilder::from_provider(Arc::new(provider))
        .build()
        .await
        .unwrap();
    client
        .copy(
            "source",
            "destination",
            CopyOptions {
                source_conditions: GetConditions {
                    version: Some(version),
                    ..Default::default()
                },
                destination: WriteOptions {
                    if_none_match: Some("*".into()),
                    ..Default::default()
                },
            },
        )
        .await
        .unwrap();
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].method, "HEAD");
    assert_eq!(requests[1].method, "GET");
    assert!(
        requests[..2]
            .iter()
            .all(|request| request.target == "/bucket/base/source?versionId=v1")
    );
    assert_eq!(requests[1].headers["if-match"], "\"old\"");
    assert_eq!(requests[2].method, "PUT");
    assert_eq!(requests[2].headers["x-amz-meta-tag"], "old-tag");
    assert_eq!(requests[2].body, "old!");
}

#[tokio::test]
async fn copy_http_success_requires_completed_xml_publication() {
    for body in [
        "<CopyObjectResult/>",
        "garbage",
        "<Unexpected><ETag>&quot;x&quot;</ETag></Unexpected>",
        "<CopyObjectResult><ETag>&quot;x&quot;</ETag></CopyObjectResult><Error/>",
    ] {
        let server = Server::new(vec![
            Response::head("\"old\"", "v1", "old"),
            Response::xml(body),
        ])
        .await;
        assert_eq!(
            server
                .provider()
                .copy_object(&key("source"), &key("dest"), &CopyOptions::default())
                .await
                .unwrap_err()
                .kind,
            ErrorKind::Integrity
        );
    }
}

#[tokio::test]
async fn mapped_versioned_deletes_require_the_committed_source_version() {
    let deleted = || Response {
        status: 204,
        headers: String::new(),
        body: String::new(),
    };
    let server = Server::new(vec![
        Response::head("\"latest\"", "v2", "backend"),
        deleted(),
        deleted(),
    ])
    .await;
    let provider = server.provider();
    let tracked = multi_storage_client::SourceVersion {
        scope: provider.backend_fingerprint(),
        value: "version:v2".into(),
    };
    let mut report = ObjectMetadata::file(key("physical/report"), 4);
    report.source_version = Some(tracked.clone());
    let mut batch = report.clone();
    batch.key = key("physical/batch");
    let catalog = WritableMetadata::with_entries(
        [
            ("report", report),
            ("batch", batch),
            ("unknown", ObjectMetadata::file(key("physical/unknown"), 4)),
        ],
        None,
    );
    let client = StorageClientBuilder::from_provider(Arc::new(provider))
        .with_metadata_provider(Arc::new(catalog))
        .build()
        .await
        .unwrap();
    let historical = DeleteOptions {
        version: Some(multi_storage_client::SourceVersion {
            scope: tracked.scope.clone(),
            value: "version:v1".into(),
        }),
        ..DeleteOptions::default()
    };
    let error = client
        .delete("report", false, historical.clone())
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::PreconditionFailed);
    let refused = client
        .delete_many(&[key("batch"), key("unknown")], historical)
        .await
        .unwrap();
    assert!(refused.succeeded.is_empty());
    assert_eq!(
        refused
            .failed
            .iter()
            .map(|item| (item.index, item.error.kind))
            .collect::<Vec<_>>(),
        [
            (0, ErrorKind::PreconditionFailed),
            (1, ErrorKind::Unsupported)
        ]
    );
    assert!(server.requests.lock().unwrap().is_empty());
    client.commit_updates().await.unwrap();
    for path in ["report", "batch", "unknown"] {
        assert!(client.info(path, InfoOptions::default()).await.is_ok());
    }

    let matching = DeleteOptions {
        version: Some(tracked),
        ..DeleteOptions::default()
    };
    client
        .delete("report", false, matching.clone())
        .await
        .unwrap();
    let result = client.delete_many(&[key("batch")], matching).await.unwrap();
    assert_eq!(result.succeeded, [0]);
    assert!(result.failed.is_empty());
    client.commit_updates().await.unwrap();
    for path in ["report", "batch"] {
        let entry = client.info(path, InfoOptions::default()).await;
        assert_eq!(entry.unwrap_err().kind, ErrorKind::NotFound);
    }
    server.done().await;
    let requests = server.requests.lock().unwrap();
    let requests: Vec<_> = requests
        .iter()
        .map(|request| (request.method.as_str(), request.target.as_str()))
        .collect();
    assert_eq!(
        requests,
        [
            ("HEAD", "/bucket/base/physical/report?versionId=v2"),
            ("DELETE", "/bucket/base/physical/report?versionId=v2"),
            ("DELETE", "/bucket/base/physical/batch?versionId=v2"),
        ]
    );
}

#[tokio::test]
async fn conditional_delete_uses_etag_and_version_and_rejects_conflicting_scope() {
    let server = Server::new(vec![Response {
        status: 204,
        headers: String::new(),
        body: String::new(),
    }])
    .await;
    let provider = server.provider();
    provider
        .delete_object(
            &key("日本語/%28name%29+ space?#.txt"),
            &DeleteOptions {
                if_match: Some("\"expected\"".into()),
                version: Some(multi_storage_client::SourceVersion {
                    scope: provider.backend_fingerprint(),
                    value: "version:v1".into(),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    server.done().await;
    {
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests[0].method, "DELETE");
        assert_eq!(requests[0].headers["if-match"], "\"expected\"");
        assert_eq!(
            requests[0].target,
            "/bucket/base/%E6%97%A5%E6%9C%AC%E8%AA%9E/%2528name%2529%2B%20space%3F%23.txt?versionId=v1"
        );
    }
    for options in [
        DeleteOptions {
            if_none_match: Some("*".into()),
            ..Default::default()
        },
        DeleteOptions {
            version: Some(multi_storage_client::SourceVersion {
                scope: "other".into(),
                value: "etag:x".into(),
            }),
            ..Default::default()
        },
    ] {
        assert!(
            provider
                .delete_object(&key("object"), &options)
                .await
                .is_err()
        );
    }
    assert_eq!(
        provider
            .delete_object(&ObjectPath::default(), &DeleteOptions::default())
            .await
            .unwrap_err()
            .kind,
        ErrorKind::InvalidPath
    );
}

#[tokio::test]
async fn single_delete_checks_the_requested_generation_once_before_retrying_deletion() {
    for historical in [false, true] {
        let server = Server::new(vec![
            Response::head("\"old\"", "v1", "tag"),
            Response {
                status: 503,
                headers: String::new(),
                body: "<Error><Code>SlowDown</Code></Error>".into(),
            },
            Response {
                status: 204,
                headers: String::new(),
                body: String::new(),
            },
        ])
        .await;
        let provider = server.provider();
        let version = historical.then(|| multi_storage_client::SourceVersion {
            scope: provider.backend_fingerprint(),
            value: "version:v1".into(),
        });
        let client = StorageClientBuilder::from_provider(Arc::new(provider))
            .with_retry_policy(multi_storage_client::RetryPolicy {
                max_attempts: 2,
                initial_delay_ms: 1,
                max_delay_ms: 1,
                jitter: false,
                ..Default::default()
            })
            .unwrap()
            .build()
            .await
            .unwrap();
        client
            .delete(
                "object",
                false,
                DeleteOptions {
                    version,
                    if_match: Some("\"old\"".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        server.done().await;
        let requests = server.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .map(|request| request.method.as_str())
                .collect::<Vec<_>>(),
            ["HEAD", "DELETE", "DELETE"]
        );
        let target = if historical {
            "/bucket/base/object?versionId=v1"
        } else {
            "/bucket/base/object"
        };
        assert!(requests.iter().all(|request| request.target == target));
        for request in &requests[1..] {
            assert_eq!(request.headers["if-match"], "\"old\"");
        }
    }
}

#[tokio::test]
async fn single_delete_never_mutates_after_a_failed_existence_check() {
    for (status, expected, attempts, historical) in [
        (404, ErrorKind::NotFound, 1, false),
        (404, ErrorKind::NotFound, 1, true),
        (403, ErrorKind::PermissionDenied, 1, false),
        (503, ErrorKind::Unavailable, 2, false),
    ] {
        let server = Server::new(
            (0..attempts)
                .map(|_| Response {
                    status,
                    headers: String::new(),
                    body: String::new(),
                })
                .collect(),
        )
        .await;
        let provider = server.provider();
        let version = historical.then(|| multi_storage_client::SourceVersion {
            scope: provider.backend_fingerprint(),
            value: "version:v1".into(),
        });
        let client = StorageClientBuilder::from_provider(Arc::new(provider))
            .with_retry_policy(multi_storage_client::RetryPolicy {
                max_attempts: 2,
                initial_delay_ms: 1,
                max_delay_ms: 1,
                jitter: false,
                ..Default::default()
            })
            .unwrap()
            .build()
            .await
            .unwrap();
        let error = client
            .delete(
                "object",
                false,
                DeleteOptions {
                    version,
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind, expected);
        server.done().await;
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), attempts);
        assert!(requests.iter().all(|request| request.method == "HEAD"));
        assert!(requests.iter().all(|request| {
            request.target
                == if historical {
                    "/bucket/base/object?versionId=v1"
                } else {
                    "/bucket/base/object"
                }
        }));
    }
}

#[tokio::test]
async fn batch_deletion_preserves_input_indices_and_partial_failure_details() {
    let server=Server::new(vec![Response::xml("<DeleteResult><Deleted><Key>base/third</Key></Deleted><Error><Key>base/second</Key><Code>AccessDenied</Code><Message>secret</Message></Error><Deleted><Key>base/first&amp;☃</Key></Deleted></DeleteResult>")]).await;
    let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
        .build()
        .await
        .unwrap();
    let keys = vec![key("first&☃"), key("second"), key("third")];
    let result = client
        .delete_many(&keys, DeleteOptions::default())
        .await
        .unwrap();
    assert_eq!(result.succeeded, vec![0, 2]);
    assert_eq!(result.failed.len(), 1);
    assert_eq!(result.failed[0].index, 1);
    assert_eq!(result.failed[0].error.kind, ErrorKind::PermissionDenied);
    assert!(!format!("{:?}", result.failed).contains("secret"));
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].target.contains("delete="));
    assert!(requests[0].body.contains("first&amp;☃"));
    assert!(requests[0].headers.contains_key("content-md5"));
}

#[tokio::test]
async fn mapped_batch_delete_batches_physical_keys_and_reports_staging_failures() {
    let server = Server::new(vec![Response::xml(concat!(
        "<DeleteResult>",
        "<Error><Key>base/physical/denied</Key><Code>AccessDenied</Code></Error>",
        "<Deleted><Key>base/physical/staging</Key></Deleted>",
        "</DeleteResult>",
    ))])
    .await;
    let mut link = ObjectMetadata::file(key("link"), 0);
    link.kind = ObjectKind::Symlink;
    link.symlink_target = Some("good".into());
    let catalog = WritableMetadata::with_entries(
        [
            ("deny", ObjectMetadata::file(key("physical/denied"), 4)),
            ("alias", ObjectMetadata::file(key("physical/shared"), 4)),
            ("good", ObjectMetadata::file(key("physical/shared"), 4)),
            (
                "bad_stage",
                ObjectMetadata::file(key("physical/staging"), 4),
            ),
            ("link", link),
        ],
        Some("bad_stage"),
    );
    let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
        .with_metadata_provider(Arc::new(catalog))
        .build()
        .await
        .unwrap();
    let paths = ["missing", "deny", "bad_stage", "link", "alias", "good"].map(key);
    let result = client
        .delete_many(&paths, DeleteOptions::default())
        .await
        .unwrap();
    assert_eq!(result.succeeded, [0, 3, 4, 5]);
    let failures: Vec<_> = result
        .failed
        .iter()
        .map(|failure| (failure.index, failure.source.as_str(), failure.error.kind))
        .collect();
    assert_eq!(
        failures,
        [
            (1, "deny", ErrorKind::PermissionDenied),
            (2, "bad_stage", ErrorKind::AmbiguousOutcome)
        ]
    );
    let staging_error = &result.failed[1].error;
    assert_eq!(staging_error.key.as_deref(), Some("bad_stage"));
    assert!(
        staging_error
            .message
            .contains("metadata staging target missing")
    );
    assert!(!staging_error.retryable);

    client.commit_updates().await.unwrap();
    for path in ["alias", "good", "link"] {
        assert_eq!(
            client
                .info(path, InfoOptions::default())
                .await
                .unwrap_err()
                .kind,
            ErrorKind::NotFound
        );
    }
    for path in ["deny", "bad_stage"] {
        assert!(client.info(path, InfoOptions::default()).await.is_ok());
    }

    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "POST");
    assert!(requests[0].target.contains("delete="));
    assert_eq!(requests[0].body.matches("<Key>").count(), 2);
    assert!(!requests[0].body.contains("base/physical/shared"));
}

#[tokio::test]
async fn mapped_conditional_delete_preserves_s3_missing_failures() {
    for (retry, expected) in [
        (false, ErrorKind::NotFound),
        (true, ErrorKind::AmbiguousOutcome),
    ] {
        let mut responses = vec![Response::head("\"etag\"", "v1", "backend")];
        for _ in 0..2 {
            if retry {
                responses.push(Response {
                    status: 503,
                    headers: String::new(),
                    body: "<Error><Code>SlowDown</Code></Error>".into(),
                });
            }
            responses.push(Response {
                status: 404,
                headers: String::new(),
                body: String::new(),
            });
        }
        let server = Server::new(responses).await;
        let catalog = WritableMetadata::with_entries(
            [("report", ObjectMetadata::file(key("physical/report"), 4))],
            None,
        );
        let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
            .with_metadata_provider(Arc::new(catalog))
            .with_retry_policy(multi_storage_client::RetryPolicy {
                max_attempts: 2,
                initial_delay_ms: 1,
                max_delay_ms: 1,
                jitter: false,
                ..Default::default()
            })
            .unwrap()
            .build()
            .await
            .unwrap();
        let options = DeleteOptions {
            if_match: Some("*".into()),
            ..DeleteOptions::default()
        };
        assert_eq!(
            client
                .delete("report", false, options.clone())
                .await
                .unwrap_err()
                .kind,
            expected
        );
        let batch = client.delete_many(&[key("report")], options).await.unwrap();
        assert!(batch.succeeded.is_empty());
        assert_eq!(batch.failed[0].error.kind, expected);
        client.commit_updates().await.unwrap();
        assert!(client.info("report", InfoOptions::default()).await.is_ok());
        server.done().await;
    }
}

#[tokio::test]
async fn mapped_s3_write_stages_non_string_attributes_without_sending_them() {
    let server = Server::new(vec![Response::head("\"etag\"", "v1", "backend")]).await;
    let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
        .with_metadata_provider(Arc::new(WritableMetadata::default()))
        .build()
        .await
        .unwrap();
    let scores = serde_json::json!([1, 2]);
    client
        .write(
            "report",
            bytes::Bytes::from_static(b"data"),
            WriteOptions {
                attributes: BTreeMap::from([("scores".into(), scores.clone())]),
                content_type: Some("text/plain".into()),
                ..WriteOptions::default()
            },
        )
        .await
        .unwrap();
    let entry = client
        .info("report", InfoOptions { strict: false })
        .await
        .unwrap();
    assert_eq!(entry.attributes["scores"], scores);
    assert_eq!(entry.attributes.len(), 1);
    assert_eq!(entry.etag.as_deref(), Some("\"etag\""));
    assert_eq!(entry.content_length, 4);
    assert!(entry.source_version.is_some());

    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "PUT");
    assert_eq!(requests[0].target, "/bucket/base/physical/report");
    assert_eq!(requests[0].headers["content-type"], "text/plain");
    assert!(!requests[0].headers.contains_key("x-amz-meta-scores"));
}

#[tokio::test]
async fn batch_delete_reports_a_precondition_after_a_transient_attempt_as_ambiguous() {
    let server = Server::new(vec![
        Response {
            status: 503,
            headers: String::new(),
            body: "<Error><Code>SlowDown</Code></Error>".into(),
        },
        Response {
            status: 412,
            headers: String::new(),
            body: "<Error><Code>PreconditionFailed</Code></Error>".into(),
        },
    ])
    .await;
    let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
        .with_retry_policy(multi_storage_client::RetryPolicy {
            max_attempts: 2,
            initial_delay_ms: 1,
            max_delay_ms: 1,
            jitter: false,
            ..Default::default()
        })
        .unwrap()
        .build()
        .await
        .unwrap();
    let result = client
        .delete_many(
            &[key("a")],
            DeleteOptions {
                if_match: Some("\"old\"".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(result.succeeded.is_empty());
    assert_eq!(result.failed[0].error.kind, ErrorKind::AmbiguousOutcome);
    assert_eq!(server.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn historical_reads_obtain_size_and_etag_from_the_requested_version() {
    let mut current = Response::head("\"current\"", "v2", "current");
    current.body = "a longer current object".into();
    let mut responses = vec![current];
    for operation in 0..3 {
        responses.push(Response::head("\"old\"", "v1", "old"));
        let ranged = operation == 2;
        let mut response = Response::head("\"old\"", "v1", "old");
        response.status = if ranged { 206 } else { 200 };
        if ranged {
            response.headers.push_str("Content-Range: bytes 0-3/4\r\n");
        }
        response.body = "old!".into();
        responses.push(response);
    }
    let server = Server::new(responses).await;
    let provider = Arc::new(server.provider());
    let mut version = provider
        .get_object_metadata(&key("a"))
        .await
        .unwrap()
        .source_version
        .unwrap();
    version.value = "version:v1".into();
    let client = StorageClientBuilder::from_provider(provider)
        .build()
        .await
        .unwrap();
    let options = ReadOptions {
        conditions: GetConditions {
            version: Some(version),
            ..Default::default()
        },
        ..Default::default()
    };
    assert_eq!(client.read("a", options.clone()).await.unwrap(), "old!");
    let directory = tempfile::tempdir().unwrap();
    let output = directory.path().join("download");
    client
        .download_file("a", &output, options.clone())
        .await
        .unwrap();
    assert_eq!(std::fs::metadata(&output).unwrap().len(), 4);
    assert_eq!(std::fs::read(output).unwrap(), b"old!");
    assert_eq!(
        client
            .read(
                "a",
                ReadOptions {
                    range: Some((multi_storage_client::ByteRange::new(0, 4).unwrap()).into()),
                    ..options
                }
            )
            .await
            .unwrap(),
        "old!"
    );
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 7);
    for request in &requests[1..] {
        assert!(
            request.target.contains("versionId=v1"),
            "{}",
            request.target
        );
        if request.method == "GET" {
            assert!(
                request
                    .headers
                    .get("if-match")
                    .is_none_or(|etag| etag == "\"old\"")
            );
        }
    }
}

#[tokio::test]
async fn malformed_batch_outcomes_never_become_success_or_panic() {
    for body in [
        "<DeleteResult/>",
        "<DeleteResult><Error><Key>unknown</Key><Code>AccessDenied</Code></Error></DeleteResult>",
        "<DeleteResult><Deleted><Key>base/a</Key></Deleted><Deleted><Key>base/a</Key></Deleted></DeleteResult>",
        "<Error/>",
        "broken",
        "<Unexpected><Deleted><Key>base/a</Key></Deleted></Unexpected>",
        "<DeleteResult><Deleted><Key>base/a</Key></Deleted></DeleteResult><Error/>",
    ] {
        let server = Server::new(vec![Response::xml(body)]).await;
        let result = server
            .provider()
            .delete_objects(&[key("a")], &DeleteOptions::default())
            .await;
        assert!(result.succeeded.is_empty(), "{body}");
        assert_eq!(result.failed[0].error.kind, ErrorKind::Integrity, "{body}");
    }
}

#[tokio::test]
async fn batch_requests_are_bounded_and_invalid_inputs_keep_their_indices() {
    let response = |start: usize, end: usize| {
        let mut body = String::from("<DeleteResult>");
        for index in start..end {
            write!(body, "<Deleted><Key>base/key-{index}</Key></Deleted>").unwrap();
        }
        body.push_str("</DeleteResult>");
        Response::xml(body)
    };
    let server = Server::new(vec![response(0, 1000), response(1000, 1001)]).await;
    let mut keys = (0..1001)
        .map(|i| key(&format!("key-{i}")))
        .collect::<Vec<_>>();
    keys.insert(500, ObjectPath::default());
    let result = server
        .provider()
        .delete_objects(&keys, &DeleteOptions::default())
        .await;
    assert_eq!(result.succeeded.len(), 1001);
    assert_eq!(result.failed.len(), 1);
    assert_eq!(result.failed[0].index, 500);
    assert_eq!(result.failed[0].error.kind, ErrorKind::InvalidPath);
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].body.matches("<Object>").count(), 1000);
    assert_eq!(requests[1].body.matches("<Object>").count(), 1);
}

#[tokio::test]
async fn destination_copy_conditions_decline_before_network_mutation() {
    let server = Server::new(vec![]).await;
    let error = server
        .provider()
        .copy_object(
            &key("src"),
            &key("dst"),
            &CopyOptions {
                destination: WriteOptions {
                    if_none_match: Some("*".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind, ErrorKind::Unsupported);
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn native_copy_metadata_override_retains_standard_content_properties() {
    let mut head = Response::head("\"old\"", "v1", "inherited");
    head.headers.push_str("Cache-Control: max-age=3600\r\nContent-Encoding: gzip\r\nContent-Language: en\r\nContent-Disposition: attachment\r\n");
    let server = Server::new(vec![
        head,
        Response::xml("<CopyObjectResult><ETag>&quot;new&quot;</ETag></CopyObjectResult>"),
    ])
    .await;
    server
        .provider()
        .copy_object(
            &key("source"),
            &key("destination"),
            &CopyOptions {
                destination: WriteOptions {
                    attributes: BTreeMap::from([("new".into(), "value".into())]),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
    server.done().await;
    let requests = server.requests.lock().unwrap();
    let copy = &requests[1];
    assert_eq!(copy.headers["x-amz-metadata-directive"], "REPLACE");
    assert_eq!(copy.headers["x-amz-meta-new"], "value");
    assert!(!copy.headers.contains_key("x-amz-meta-tag"));
    assert_eq!(copy.headers["content-type"], "text/plain");
    assert_eq!(copy.headers["cache-control"], "max-age=3600");
    assert_eq!(copy.headers["content-encoding"], "gzip");
    assert_eq!(copy.headers["content-language"], "en");
    assert_eq!(copy.headers["content-disposition"], "attachment");
}

#[tokio::test]
async fn unstable_versions_invalid_keys_and_metadata_reject_before_requests() {
    let server = Server::new(vec![]).await;
    let provider = server.provider();
    for token in [
        "version:null",
        "version:",
        "etag:*",
        "etag:  ",
        "etag:a,b",
        "etag:W/\"weak\"",
    ] {
        let version = multi_storage_client::SourceVersion {
            scope: provider.backend_fingerprint(),
            value: token.into(),
        };
        assert_eq!(
            provider
                .delete_object(
                    &key("object"),
                    &DeleteOptions {
                        version: Some(version.clone()),
                        ..Default::default()
                    }
                )
                .await
                .unwrap_err()
                .kind,
            ErrorKind::PreconditionFailed
        );
        assert_eq!(
            provider
                .get_object(
                    &key("object"),
                    &GetConditions {
                        version: Some(version),
                        ..Default::default()
                    }
                )
                .await
                .err()
                .unwrap()
                .kind,
            ErrorKind::PreconditionFailed
        );
    }
    assert_eq!(
        provider
            .delete_object(&key("bad\nkey"), &DeleteOptions::default())
            .await
            .unwrap_err()
            .kind,
        ErrorKind::InvalidPath
    );
    for attributes in [
        BTreeMap::from([("Name".into(), "one".into()), ("name".into(), "two".into())]),
        BTreeMap::from([("MSC-SYMLINK-TARGET".into(), "../escape".into())]),
    ] {
        assert!(
            provider
                .copy_object(
                    &key("source"),
                    &key("destination"),
                    &CopyOptions {
                        destination: WriteOptions {
                            attributes,
                            ..Default::default()
                        },
                        ..Default::default()
                    }
                )
                .await
                .is_err()
        );
    }
    assert!(server.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn null_version_uses_etag_and_poisoned_link_metadata_is_rejected() {
    let mut link = Response::head("\"link\"", "null", "tag");
    link.headers
        .push_str("x-amz-meta-MSC-SYMLINK-TARGET: destination\r\n");
    let mut ranged = Response::head("\"stable\"", "null", "tag");
    ranged.status = 206;
    ranged.headers.push_str("Content-Range: bytes 0-3/4\r\n");
    ranged.body = "data".into();
    let server = Server::new(vec![
        Response::head("\"stable\"", "null", "tag"),
        ranged,
        link,
    ])
    .await;
    let provider = server.provider();
    let version = provider
        .get_object_metadata(&key("object"))
        .await
        .unwrap()
        .source_version
        .unwrap();
    assert_eq!(version.value, "etag:\"stable\"");
    let bytes = provider
        .get_object_range(
            &key("object"),
            multi_storage_client::ByteRange::new(0, 4).unwrap(),
            &GetConditions {
                version: Some(version),
                if_match: Some("*".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(bytes, "data");
    assert_eq!(
        server.requests.lock().unwrap()[1].headers["if-match"],
        "\"stable\""
    );
    assert_eq!(
        provider
            .get_object_metadata(&key("link"))
            .await
            .unwrap_err()
            .kind,
        ErrorKind::Integrity
    );
}

#[test]
fn native_environment_settings_are_checked_in_isolated_processes() {
    for scenario in ["anonymous", "express", "encrypted", "requester"] {
        let mut command = std::process::Command::new(std::env::current_exe().unwrap());
        command.args([
            "--exact",
            "native_environment_child_probe",
            "--ignored",
            "--nocapture",
        ]);
        for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("AWS_")) {
            command.env_remove(name);
        }
        command.env("MSC_S3_NATIVE_SCENARIO", scenario);
        match scenario {
            "anonymous" => {
                command.env("AWS_SKIP_SIGNATURE", "1");
            }
            "express" => {
                command.env("AWS_S3_EXPRESS", "yes");
            }
            "encrypted" => {
                command
                    .env("AWS_SERVER_SIDE_ENCRYPTION", "aws:kms")
                    .env("AWS_SSE_KMS_KEY_ID", "test-kms-key");
            }
            "requester" => {
                command
                    .env("AWS_REQUEST_PAYER", "on")
                    .env("AWS_UNSIGNED_PAYLOAD", "1");
            }
            _ => unreachable!(),
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{scenario}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[tokio::test]
#[ignore = "subprocess probe invoked by isolated environment regression"]
async fn native_environment_child_probe() {
    let scenario = std::env::var("MSC_S3_NATIVE_SCENARIO").unwrap();
    if scenario == "express" {
        let error = S3Provider::new(
            S3Options {
                base_path: "bucket".into(),
                ..Default::default()
            },
            None,
        )
        .unwrap_err();
        assert_eq!(error.kind, ErrorKind::InvalidConfig);
        return;
    }
    let responses = if scenario == "requester" || scenario == "anonymous" {
        vec![Response {
            status: 204,
            headers: String::new(),
            body: String::new(),
        }]
    } else {
        vec![]
    };
    let server = Server::new(responses).await;
    let provider = server.provider();
    match scenario.as_str() {
        "anonymous" => {
            provider
                .delete_object(&key("object"), &DeleteOptions::default())
                .await
                .unwrap();
            server.done().await;
            assert!(
                !server.requests.lock().unwrap()[0]
                    .headers
                    .contains_key("authorization")
            );
        }
        "encrypted" => {
            assert_eq!(
                provider.capabilities().server_side_copy,
                multi_storage_client::CopyScope::None
            );
            assert_eq!(
                provider
                    .copy_object(&key("source"), &key("destination"), &CopyOptions::default())
                    .await
                    .unwrap_err()
                    .kind,
                ErrorKind::Unsupported
            );
            assert!(server.requests.lock().unwrap().is_empty());
        }
        "requester" => {
            provider
                .delete_object(&key("object"), &DeleteOptions::default())
                .await
                .unwrap();
            server.done().await;
            let requests = server.requests.lock().unwrap();
            assert_eq!(requests[0].headers["x-amz-request-payer"], "requester");
            assert_eq!(
                requests[0].headers["x-amz-content-sha256"],
                "UNSIGNED-PAYLOAD"
            );
            assert!(requests[0].headers["authorization"].contains("x-amz-request-payer"));
        }
        _ => panic!("unexpected scenario"),
    }
}

#[tokio::test]
async fn copy_http_success_with_service_error_is_typed_and_redacted() {
    for (code, kind) in [
        ("InternalError", ErrorKind::Unavailable),
        ("SlowDown", ErrorKind::RateLimited),
        ("AccessDenied", ErrorKind::PermissionDenied),
        ("NoSuchKey", ErrorKind::NotFound),
    ] {
        let server = Server::new(vec![
            Response::head("\"source\"", "v1", "tag"),
            Response::xml(format!(
                "<Error><Code>{code}</Code><Message>secret-value</Message></Error>"
            )),
        ])
        .await;
        let error = server
            .provider()
            .copy_object(&key("source"), &key("target"), &CopyOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.kind, kind);
        assert_eq!(error.http_status, Some(200));
        assert!(!format!("{error:?}").contains("secret-value"));
    }
}

#[tokio::test]
async fn suffix_read_uses_one_get_with_native_suffix_header() {
    let server = Server::new(vec![Response { status: 206,
        headers: "Content-Range: bytes 7-9/10\r\nETag: \"v1\"\r\nLast-Modified: Tue, 06 Oct 2026 12:00:00 GMT\r\n".into(), body: "789".into() }]).await;
    let client = StorageClientBuilder::from_provider(Arc::new(server.provider()))
        .build()
        .await
        .unwrap();
    let result = client
        .read(
            "tail",
            ReadOptions {
                range: Some((multi_storage_client::SuffixRange::new(3).unwrap()).into()),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result, "789");
    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method, "GET");
    assert_eq!(requests[0].headers["range"], "bytes=-3");
}

#[tokio::test]
async fn bundle_signing_observes_atomic_file_credential_rotation() {
    let server = Server::new(vec![Response::xml("payload"), Response::xml("payload")]).await;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("credentials.json");
    let replacement = directory.path().join("replacement.json");
    let backend = bundle::backend(
        "s3",
        serde_json::json!({"base_path": "bucket", "endpoint_url": server.endpoint}),
    )
    .with_credentials_provider(Arc::new(FileCredentialsProvider::new(&path)));
    let client = StorageClientBuilder::from_provider_bundle(Arc::new(bundle::TestBundle::new(
        BTreeMap::from([("child".into(), backend)]),
        None,
    )))
    .build()
    .await
    .unwrap();

    std::fs::write(
        &path,
        r#"{"access_key":"original-access","secret_key":"test-secret"}"#,
    )
    .unwrap();
    assert_eq!(
        client.read("file", ReadOptions::default()).await.unwrap(),
        "payload"
    );
    std::fs::write(
        &replacement,
        r#"{"access_key":"rotated-access","secret_key":"test-secret"}"#,
    )
    .unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    assert_eq!(
        client.read("file", ReadOptions::default()).await.unwrap(),
        "payload"
    );
    client.shutdown().await.unwrap();

    server.done().await;
    let requests = server.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (request, access_key) in requests.iter().zip(["original-access", "rotated-access"]) {
        assert!(
            request.headers["authorization"].contains(&format!("Credential={access_key}/")),
            "request should have used fixture key {access_key}"
        );
    }
}

struct BundleCredentialSource {
    name: &'static str,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl CredentialsProvider for BundleCredentialSource {
    async fn credentials(&self) -> multi_storage_client::Result<Credentials> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Credentials::Aws(AwsCredentials {
            access_key_id: SecretString::new(format!("{}-{call}", self.name)),
            secret_access_key: SecretString::new("test-secret"),
            session_token: Some(SecretString::new(format!("{}-token-{call}", self.name))),
            expires_at: (self.name == "left" && call == 0)
                .then(|| chrono::Utc::now() + chrono::Duration::seconds(30)),
        }))
    }
}

#[tokio::test]
async fn provider_bundle_signs_with_independent_lazy_and_refreshable_credentials() {
    use std::sync::atomic::Ordering;

    fn response() -> Response {
        Response {
            status: 206,
            headers: "Content-Range: bytes 7-9/10\r\nETag: \"v1\"\r\nLast-Modified: Tue, 06 Oct 2026 12:00:00 GMT\r\n".into(),
            body: "789".into(),
        }
    }
    let left = Server::new(vec![response(), response()]).await;
    let right = Server::new(vec![response(), response()]).await;
    let left_source = Arc::new(BundleCredentialSource {
        name: "left",
        calls: 0.into(),
    });
    let right_source = Arc::new(BundleCredentialSource {
        name: "right",
        calls: 0.into(),
    });
    let directory = tempfile::tempdir().unwrap();
    let client = bundle::builder(&directory.path().join("config.json"), {
        let left_endpoint = left.endpoint.clone();
        let right_endpoint = right.endpoint.clone();
        let left_source = left_source.clone();
        let right_source = right_source.clone();
        move || {
            bundle::TestBundle::new(
                BTreeMap::from([
                    (
                        "left".into(),
                        bundle::backend(
                            "s3",
                            serde_json::json!({
                                "base_path": "left-bucket/base", "endpoint_url": left_endpoint
                            }),
                        )
                        .with_credentials_provider(left_source.clone()),
                    ),
                    (
                        "right".into(),
                        bundle::backend(
                            "s8k",
                            serde_json::json!({
                                "base_path": "right-bucket/base", "endpoint_url": right_endpoint
                            }),
                        )
                        .with_credentials_provider(right_source.clone()),
                    ),
                ]),
                Some(Arc::new(bundle::RoutingMetadata::new(&[
                    ("a", Some("left"), "shared"),
                    ("b", Some("right"), "shared"),
                ]))),
            )
        }
    })
    .build()
    .await
    .unwrap();

    assert!(client.is_file("a").await.unwrap());
    assert_eq!(left_source.calls.load(Ordering::SeqCst), 0);
    assert_eq!(right_source.calls.load(Ordering::SeqCst), 0);
    let options = ReadOptions {
        range: Some(multi_storage_client::SuffixRange::new(3).unwrap().into()),
        ..ReadOptions::default()
    };
    for path in ["a", "b", "b"] {
        assert_eq!(client.read(path, options.clone()).await.unwrap(), "789");
    }
    assert_eq!(left_source.calls.load(Ordering::SeqCst), 1);
    assert_eq!(right_source.calls.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(client.read("a", options).await.unwrap(), "789");
    client.shutdown().await.unwrap();

    for (server, name, generations) in [(&left, "left", [0, 1]), (&right, "right", [0, 0])] {
        server.done().await;
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (request, generation) in requests.iter().zip(generations) {
            assert_eq!(request.target, format!("/{name}-bucket/base/shared"));
            assert!(
                request.headers["authorization"]
                    .contains(&format!("Credential={name}-{generation}/"))
            );
            assert_eq!(
                request.headers["x-amz-security-token"],
                format!("{name}-token-{generation}")
            );
        }
    }
}
