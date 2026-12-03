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

//! Read-only metadata snapshots from Python-compatible JSON indexes and JSONL parts.
use super::{BaseStorageProvider, StorageBackend, StorageProvider, metadata::MAX_SYMLINK_HOPS};
use crate::filter::AttributeFilter;
use crate::{
    ErrorKind, ListOptions, MetadataProvider, MetadataStream, MscError, ObjectKind, ObjectMetadata,
    ObjectPath, ReadOptions, ResolvedPath, ResolvedPathState, Result, StorageClient,
};
use async_stream::try_stream;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use globset::GlobBuilder;
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    ops::Bound::{self, Excluded, Included, Unbounded},
    sync::Arc,
};
use tokio_util::{
    codec::{FramedRead, LinesCodec, LinesCodecError},
    io::StreamReader,
};

const MANIFESTS: &str = ".msc_manifests";
const INDEX: &str = "msc_manifest_index.json";
const MAX_RECORD_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
struct Index {
    version: String,
    format: Option<String>,
    parts: Vec<Part>,
}

#[derive(Deserialize)]
struct Part {
    path: String,
}

#[derive(Deserialize)]
struct Row {
    key: String,
    size_bytes: u64,
    last_modified: DateTime<Utc>,
    #[serde(rename = "type", default)]
    kind: ObjectKind,
    physical_path: Option<String>,
    symlink_target: Option<String>,
    etag: Option<String>,
    content_type: Option<String>,
    storage_class: Option<String>,
    metadata: Option<BTreeMap<String, serde_json::Value>>,
}

struct Record {
    metadata: ObjectMetadata,
    physical_path: Option<ObjectPath>,
}

impl Record {
    fn listing_metadata(&self, include_attributes: bool) -> ObjectMetadata {
        let metadata = &self.metadata;
        ObjectMetadata {
            key: metadata.key.clone(),
            kind: metadata.kind,
            content_length: metadata.content_length,
            last_modified: metadata.last_modified,
            etag: metadata.etag.clone(),
            source_version: metadata.source_version.clone(),
            symlink_target: metadata.symlink_target.clone(),
            attributes: if include_attributes {
                metadata.attributes.clone()
            } else {
                BTreeMap::new()
            },
            provider_fields: metadata.provider_fields.clone(),
        }
    }
}

impl Row {
    fn into_record(self) -> Result<Record> {
        let kind = if self.symlink_target.is_some() {
            ObjectKind::Symlink
        } else {
            self.kind
        };
        let parse_key = |raw: &str| {
            let raw = if kind == ObjectKind::Directory {
                raw.strip_suffix('/').unwrap_or(raw)
            } else {
                raw
            };
            manifest_key(raw)
        };
        let key = parse_key(&self.key)?;
        let physical_path = self.physical_path.as_deref().map(parse_key).transpose()?;
        let mut metadata = ObjectMetadata::file(key, self.size_bytes);
        metadata.kind = kind;
        metadata.last_modified = Some(self.last_modified);
        metadata.symlink_target = self.symlink_target;
        metadata.etag = self.etag;
        metadata.attributes = self.metadata.unwrap_or_default();
        for (name, value) in [
            ("content_type", self.content_type),
            ("storage_class", self.storage_class),
        ] {
            if let Some(value) = value {
                metadata.provider_fields.insert(name.into(), value);
            }
        }
        Ok(Record {
            metadata,
            physical_path,
        })
    }
}

/// An immutable snapshot indexed by logical object key.
///
/// Metadata queries and listings use the in-memory index. The manifest and the
/// mapped data can live in different storage profiles.
/// Load snapshots from publishers you trust to select keys in the data profile.
#[derive(Clone)]
pub struct ManifestMetadataProvider {
    records: Arc<BTreeMap<ObjectPath, Record>>,
}

impl ManifestMetadataProvider {
    /// Load a concrete JSON index, a directory containing the index, or the newest
    /// snapshot below the directory's `.msc_manifests` tree. An explicit index
    /// selects an index key. Each load reads the index once and uses the part
    /// paths from that publication. Publishers must keep referenced parts
    /// immutable, including when publishing a replacement index at the same key.
    /// Part paths are relative to the index's parent directory.
    /// Part paths and file keys must be canonical to preserve object identity.
    ///
    /// # Errors
    /// Returns provider errors, `ManifestNotFound` on empty discovery, `Unsupported`
    /// for multiple backends or unsupported formats or versions, and `Integrity`
    /// for malformed manifests.
    pub async fn load(storage: &StorageClient, path: impl AsRef<str>) -> Result<Self> {
        let storage = storage.physical_provider()?;
        let path = ObjectPath::new(path)?;
        let index = discover(storage, path).await?;
        let bytes = storage
            .get_object(index.as_str(), ReadOptions::default())
            .await?;
        let schema: Index = serde_json::from_slice(&bytes)
            .map_err(|error| invalid(&index, &format!("invalid index at line {}", error.line())))?;
        if !matches!(schema.version.as_str(), "1" | "1.0") {
            return Err(MscError::unsupported("manifest index version"));
        }
        let mut records = BTreeMap::new();
        for part in schema.parts {
            let part_path = manifest_key(&part.path)
                .map_err(|_| invalid(&index, "invalid or noncanonical manifest part path"))?;
            if extension(&part_path)
                .or(schema.format.as_deref())
                .unwrap_or("jsonl")
                != "jsonl"
            {
                return Err(MscError::unsupported("manifest part format"));
            }
            let path = index.resolve_link(part_path.as_str())?;
            load_part(storage, &path, &mut records).await?;
        }
        Ok(Self {
            records: Arc::new(records),
        })
    }
}

async fn discover(storage: &dyn StorageProvider, path: ObjectPath) -> Result<ObjectPath> {
    if storage.is_file(path.as_str()).await? {
        if extension(&path) != Some("json") {
            return Err(MscError::unsupported("manifest index format"));
        }
        return Ok(path);
    }
    let index_name = ObjectPath::new(INDEX)?;
    let direct = path.join(&index_name)?;
    if storage.is_file(direct.as_str()).await? {
        return Ok(direct);
    }
    let snapshots = if path.as_str().split('/').any(|part| part == MANIFESTS) {
        path
    } else {
        path.join(&ObjectPath::new(MANIFESTS)?)?
    };
    let prefix = format!("{snapshots}/");
    let mut listing = storage
        .list_objects(ListOptions {
            prefix: snapshots,
            skip_unsupported_keys: true,
            ..ListOptions::default()
        })
        .await?;
    let mut latest = None;
    while let Some(object) = listing.try_next().await? {
        if object
            .key
            .as_str()
            .strip_prefix(&prefix)
            .and_then(|suffix| suffix.split_once('/'))
            .is_some_and(|(_, name)| name == INDEX)
        {
            latest = Some(object.key);
        }
    }
    latest.ok_or_else(|| MscError::new(ErrorKind::ManifestNotFound, "no manifest index found"))
}

fn extension(path: &ObjectPath) -> Option<&str> {
    std::path::Path::new(path.as_str()).extension()?.to_str()
}

fn manifest_key(raw: &str) -> Result<ObjectPath> {
    let key = ObjectPath::new(raw)?;
    if key.is_root() || key.as_str() != raw {
        return Err(MscError::new(
            ErrorKind::InvalidPath,
            "empty or noncanonical manifest key",
        ));
    }
    Ok(key)
}

async fn load_part(
    storage: &BaseStorageProvider<dyn StorageBackend>,
    part: &ObjectPath,
    records: &mut BTreeMap<ObjectPath, Record>,
) -> Result<()> {
    let body = storage.open_manifest_part(part).await?;
    let reader = StreamReader::new(body.map_err(std::io::Error::other));
    let lines = FramedRead::new(reader, LinesCodec::new_with_max_length(MAX_RECORD_BYTES));
    let mut lines = lines.enumerate();
    while let Some((number, line)) = lines.next().await {
        let invalid_line =
            |message: &str| invalid(part, &format!("{message} at line {}", number + 1));
        let line = line.map_err(|error| match error {
            LinesCodecError::Io(error) => match error.downcast::<MscError>() {
                Ok(error) => error,
                Err(_) => invalid_line("invalid UTF-8"),
            },
            LinesCodecError::MaxLineLengthExceeded => invalid_line("record exceeds 1 MiB"),
        })?;
        if line.trim().is_empty() {
            continue;
        }
        let row: Row = serde_json::from_str(&line).map_err(|_| invalid_line("invalid record"))?;
        let record = row
            .into_record()
            .map_err(|error| invalid_line(&error.message))?;
        if records
            .insert(record.metadata.key.clone(), record)
            .is_some()
        {
            return Err(invalid_line("duplicate key"));
        }
    }
    Ok(())
}

fn invalid(path: &ObjectPath, message: &str) -> MscError {
    MscError::new(ErrorKind::Integrity, message).context("load_manifest", "manifest", path.as_str())
}

impl ManifestMetadataProvider {
    fn directory_times<'a>(
        &'a self,
        prefix: &str,
        options: &ListOptions,
        filter: Option<&AttributeFilter>,
    ) -> BTreeMap<&'a str, Option<DateTime<Utc>>> {
        let mut directories = BTreeMap::new();
        let scan_end = options
            .end_at
            .as_ref()
            .map(|end| directory_scan_end(end.as_str()));
        let start = listing_start(prefix, options);
        for (key, record) in self.records.range::<str, _>((start, Unbounded)) {
            let key = key.as_str();
            if scan_end.as_deref().is_some_and(|end| key >= end) {
                break;
            }
            let Some(relative) = key.strip_prefix(prefix) else {
                break;
            };
            let metadata = &record.metadata;
            if !matches(metadata, filter) {
                continue;
            }
            let parents = relative
                .match_indices('/')
                .map(|(index, _)| prefix.len() + index);
            let own_key = (metadata.kind == ObjectKind::Directory).then_some(key.len());
            let limit = if options.recursive { usize::MAX } else { 1 };
            for end in parents.chain(own_key).take(limit) {
                let key = &key[..end];
                if options
                    .end_at
                    .as_ref()
                    .is_some_and(|end| key > end.as_str())
                {
                    break;
                }
                if options
                    .start_after
                    .as_ref()
                    .is_some_and(|start| key <= start.as_str())
                {
                    continue;
                }
                let modified = directories.entry(key).or_insert(metadata.last_modified);
                *modified = (*modified).max(metadata.last_modified);
            }
        }
        directories
    }

    fn directory_metadata(
        &self,
        key: ObjectPath,
        modified: Option<chrono::DateTime<chrono::Utc>>,
        filter: Option<&AttributeFilter>,
        include_attributes: bool,
    ) -> ObjectMetadata {
        if let Some(record) = self.records.get(&key)
            && record.metadata.kind == ObjectKind::Directory
            && matches(&record.metadata, filter)
        {
            return record.listing_metadata(include_attributes);
        }
        let mut directory = ObjectMetadata::directory(key);
        directory.last_modified = modified;
        directory
    }
}

fn matches(metadata: &ObjectMetadata, filter: Option<&AttributeFilter>) -> bool {
    filter.is_none_or(|filter| filter.matches(&metadata.attributes))
}

fn directory_prefix(key: &ObjectPath) -> String {
    if key.is_root() {
        String::new()
    } else {
        format!("{key}/")
    }
}

fn listing_start<'a>(prefix: &'a str, options: &'a ListOptions) -> Bound<&'a str> {
    match options.start_after.as_ref() {
        Some(start) if start.as_str() >= prefix => Excluded(start.as_str()),
        _ => Included(prefix),
    }
}

fn directory_scan_end(end: &str) -> String {
    // A directory sharing a prefix with the bound may have descendants after it.
    // '0' is the exclusive lexical end of its '/' subtree.
    let split = end
        .char_indices()
        .skip(1)
        .find(|&(_, ch)| ch <= '/')
        .map_or(end.len(), |(index, _)| index);
    format!("{}0", &end[..split])
}

#[async_trait]
impl MetadataProvider for ManifestMetadataProvider {
    async fn list_objects(&self, options: ListOptions) -> Result<MetadataStream> {
        options.validate()?;
        let filter = AttributeFilter::compile(options.attribute_filter_expression.as_deref())?;
        let snapshot = self.clone();
        Ok(Box::pin(try_stream! {
            if !options.prefix_is_directory
                && let Some(record) = snapshot.records.get(&options.prefix)
                && record.metadata.kind != ObjectKind::Directory
            {
                if options.contains(&options.prefix) && matches(&record.metadata, filter.as_ref()) {
                    yield record.listing_metadata(options.include_attributes);
                }
                return;
            }

            let prefix = directory_prefix(&options.prefix);
            let directories = if options.include_directories {
                snapshot.directory_times(&prefix, &options, filter.as_ref())
            } else {
                BTreeMap::new()
            };
            let mut directories = directories.into_iter().peekable();
            let start = listing_start(&prefix, &options);
            for (key, record) in snapshot.records.range::<str, _>((start, Unbounded)) {
                let Some(relative) = key.as_str().strip_prefix(&prefix) else { break };
                if options.end_at.as_ref().is_some_and(|end| key > end) {
                    break;
                }
                if record.metadata.kind != ObjectKind::Directory
                    && (options.recursive || !relative.contains('/'))
                    && matches(&record.metadata, filter.as_ref())
                {
                    while let Some((directory, modified)) =
                        directories.next_if(|(directory, _)| *directory <= key.as_str())
                    {
                        let directory = ObjectPath::new(directory)?;
                        yield snapshot.directory_metadata(
                            directory, modified, filter.as_ref(), options.include_attributes
                        );
                    }
                    yield record.listing_metadata(options.include_attributes);
                }
            }
            for (directory, modified) in directories {
                let directory = ObjectPath::new(directory)?;
                yield snapshot.directory_metadata(
                    directory, modified, filter.as_ref(), options.include_attributes
                );
            }
        }))
    }

    async fn get_object_metadata(
        &self,
        path: &str,
        include_pending: bool,
    ) -> Result<ObjectMetadata> {
        let _ = include_pending;
        let key = ObjectPath::new(if path == "/" { "" } else { path })?;
        if key.is_root() {
            return Ok(ObjectMetadata::directory(key));
        }
        let record = self.records.get(&key);
        if let Some(record) = record
            && (!path.ends_with('/') || record.metadata.kind == ObjectKind::Directory)
        {
            return Ok(record.metadata.clone());
        }
        let prefix = directory_prefix(&key);
        if self
            .records
            .range::<str, _>((Included(prefix.as_str()), Unbounded))
            .next()
            .is_some_and(|(candidate, _)| candidate.as_str().starts_with(&prefix))
        {
            return Ok(ObjectMetadata::directory(key));
        }
        Err(MscError::new(
            ErrorKind::NotFound,
            "logical object does not exist",
        ))
    }

    async fn glob(
        &self,
        pattern: &str,
        attribute_filter_expression: Option<&str>,
    ) -> Result<Vec<ObjectPath>> {
        let matcher = GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()
            .map_err(|_| MscError::new(ErrorKind::InvalidPath, "invalid glob pattern"))?
            .compile_matcher();
        let filter = AttributeFilter::compile(attribute_filter_expression)?;
        Ok(self
            .records
            .iter()
            .filter(|(key, record)| {
                record.metadata.kind != ObjectKind::Directory
                    && matcher.is_match(key.as_str())
                    && matches(&record.metadata, filter.as_ref())
            })
            .map(|(key, _)| key.clone())
            .collect())
    }

    async fn realpath(&self, logical_path: &str) -> Result<ResolvedPath> {
        let mut key = ObjectPath::new(logical_path)?;
        if logical_path.ends_with('/') {
            return Ok(ResolvedPath {
                physical_path: key,
                state: ResolvedPathState::Untracked,
                profile: None,
            });
        }
        let mut visited = Vec::new();
        for hop in 0..=MAX_SYMLINK_HOPS {
            let Some(record) = self
                .records
                .get(&key)
                .filter(|record| record.metadata.kind != ObjectKind::Directory)
            else {
                return Ok(ResolvedPath {
                    physical_path: key,
                    state: ResolvedPathState::Untracked,
                    profile: None,
                });
            };
            if record.metadata.kind != ObjectKind::Symlink {
                return Ok(ResolvedPath {
                    physical_path: record.physical_path.clone().unwrap_or(key),
                    state: ResolvedPathState::Exists,
                    profile: None,
                });
            }
            if visited.contains(&key) {
                return Err(MscError::new(
                    ErrorKind::Integrity,
                    "manifest symlink cycle detected",
                ));
            }
            if hop == MAX_SYMLINK_HOPS {
                break;
            }
            let target = record.metadata.symlink_target.as_deref().ok_or_else(|| {
                MscError::new(ErrorKind::Integrity, "manifest symlink has no target")
            })?;
            let next = key.resolve_link(target)?;
            visited.push(key);
            key = next;
        }
        Err(MscError::new(
            ErrorKind::Integrity,
            "manifest symlink hop limit exceeded",
        ))
    }

    async fn generate_physical_path(
        &self,
        logical_path: &str,
        for_overwrite: bool,
    ) -> Result<ResolvedPath> {
        let _ = for_overwrite;
        Ok(ResolvedPath {
            physical_path: ObjectPath::new(logical_path)?,
            state: ResolvedPathState::Untracked,
            profile: None,
        })
    }
}
