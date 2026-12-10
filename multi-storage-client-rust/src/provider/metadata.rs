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

//! Logical metadata providers and shared physical symlink resolution.
use super::StorageProvider;
use crate::{
    ErrorKind, InfoOptions, ListOptions, MetadataStream, MscError, ObjectKind, ObjectMetadata,
    ObjectPath, Result, SourceVersion,
};
use async_trait::async_trait;

/// The state of a logical object in committed metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolvedPathState {
    /// An object currently exists.
    Exists,
    /// A previously tracked object was soft-deleted.
    Deleted,
    /// The path has never been tracked or has been hard-deleted.
    Untracked,
}

/// A logical path's resolution within a storage profile.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResolvedPath {
    /// Key relative to the selected physical storage profile.
    pub physical_path: ObjectPath,
    /// State in the committed metadata view.
    pub state: ResolvedPathState,
    /// Name of the physical storage profile or bundle backend. Multi-backend
    /// bundles require a name for existing objects. Single backends accept `None`.
    pub profile: Option<String>,
}

/// Physical file selected for a hard delete from one committed catalog view.
#[derive(Clone, Debug)]
pub struct ResolvedDeleteTarget {
    /// Resolved physical file with state [`ResolvedPathState::Exists`].
    pub path: ResolvedPath,
    /// Version tracked by that same catalog entry, if known.
    pub source_version: Option<SourceVersion>,
}

/// Access file metadata and map logical paths to physical storage, following
/// Python MSC's metadata provider interface.
///
/// Providers may perform network I/O. Providers that share a catalog across
/// clients must coordinate committed mapping changes with those clients.
#[async_trait]
pub trait MetadataProvider: Send + Sync {
    /// List committed objects under the path selected by `options`.
    ///
    /// The path must identify a file or directory. The lower key bound is
    /// exclusive and the upper bound is inclusive. Neither bound has to exist.
    /// Options also control whether directories and attributes are returned and
    /// whether an attribute filter is applied. Including attributes may cost
    /// additional work.
    async fn list_objects(&self, options: ListOptions) -> Result<MetadataStream>;

    /// Return metadata for an object or directory at `path`.
    ///
    /// If the path does not match a file, check whether it identifies a
    /// directory with descendants and return directory metadata. Return
    /// `NotFound` if neither exists. Set `include_pending` to include
    /// uncommitted changes. Preserve the physical source version when known.
    async fn get_object_metadata(
        &self,
        path: &str,
        include_pending: bool,
    ) -> Result<ObjectMetadata>;

    /// Return committed logical keys that match a wildcard pattern such as
    /// `*.txt` and an optional attribute filter expression.
    async fn glob(
        &self,
        pattern: &str,
        attribute_filter_expression: Option<&str>,
    ) -> Result<Vec<ObjectPath>>;

    /// Resolve the user-facing `logical_path` in committed metadata, following
    /// logical symlinks.
    ///
    /// Return the physical storage path for an existing object, along with its
    /// state. For a deleted or untracked object, the logical path is typically
    /// returned as a fallback.
    async fn realpath(&self, logical_path: &str) -> Result<ResolvedPath>;

    /// Rust extension for planning a deletion from one committed catalog view.
    /// Return `None` to retain physical bytes and remove only the logical entry.
    ///
    /// Return a physical target only for an exclusively owned regular file.
    /// Select the path and its tracked source version from the same catalog view.
    /// The provider must ensure the target cannot be reassigned, overwritten,
    /// or shared while the delete and subsequent metadata staging are in flight.
    async fn resolve_delete_target(&self, path: &str) -> Result<Option<ResolvedDeleteTarget>> {
        let entry = self.get_object_metadata(path, false).await?;
        if entry.kind == ObjectKind::Directory {
            return Err(MscError::unsupported("logical directory deletion"));
        }
        if self.should_use_soft_delete() || entry.kind == ObjectKind::Symlink {
            return Ok(None);
        }
        Err(MscError::unsupported(
            "hard delete without exclusive catalog ownership",
        ))
    }

    /// Allocate a physical storage path for writing a new or overwritten object.
    ///
    /// The provider can rewrite the logical path or allocate a unique key for
    /// deduplication or versioning. When `for_overwrite` is true, the requested
    /// path is for an existing logical object. The returned state describes
    /// whether the logical object exists in the committed view. Coordinate
    /// allocation and staging across clients that share the catalog.
    async fn generate_physical_path(
        &self,
        logical_path: &str,
        for_overwrite: bool,
    ) -> Result<ResolvedPath> {
        let _ = (logical_path, for_overwrite);
        Err(MscError::unsupported("metadata write path allocation"))
    }

    /// Track the file at the user-facing `path` using its physical storage
    /// metadata. Listings may omit the change until [`Self::commit_updates`].
    /// Repeated calls must be safe.
    async fn add_file(&self, path: &str, metadata: ObjectMetadata) -> Result<()> {
        let _ = (path, metadata);
        Err(MscError::unsupported("metadata addition"))
    }

    /// Remove the file tracked at the user-facing `path`. Listings may keep the
    /// entry until [`Self::commit_updates`]. Repeated calls must be safe.
    async fn remove_file(&self, path: &str) -> Result<()> {
        let _ = path;
        Err(MscError::unsupported("metadata removal"))
    }

    /// Persist staged metadata changes and make them visible to committed readers.
    async fn commit_updates(&self) -> Result<()> {
        Err(MscError::unsupported("metadata commit"))
    }

    /// Return true if the provider supports writes.
    fn is_writable(&self) -> bool {
        false
    }

    /// Return true if the provider permits overwriting existing files. In that
    /// case, [`Self::add_file`] accepts an existing logical path.
    fn allow_overwrites(&self) -> bool {
        false
    }

    /// Return true to keep physical data and mark the logical entry as
    /// [`ResolvedPathState::Deleted`]. Deleted entries are hidden from listings.
    /// When false, a hard delete can remove the physical file if the provider
    /// confirms exclusive ownership through [`Self::resolve_delete_target`].
    fn should_use_soft_delete(&self) -> bool {
        false
    }
}

pub(super) const MAX_SYMLINK_HOPS: usize = 8;

pub(crate) async fn resolve_metadata<P: StorageProvider + ?Sized>(
    provider: &P,
    path: &str,
    options: InfoOptions,
) -> Result<ObjectMetadata> {
    let (_, metadata) = resolve_symlink_metadata(path, |key| async move {
        provider.get_object_metadata(&key, options).await
    })
    .await?;
    Ok(metadata)
}

pub(crate) async fn resolve_symlink_metadata<Fut>(
    path: &str,
    lookup: impl Fn(String) -> Fut,
) -> Result<(ObjectPath, ObjectMetadata)>
where
    Fut: Future<Output = Result<ObjectMetadata>>,
{
    let mut key = ObjectPath::new(path)?;
    let mut visited = std::collections::BTreeSet::new();
    let mut path = path.to_owned();
    for hop in 0..=MAX_SYMLINK_HOPS {
        if !visited.insert(key.clone()) {
            return Err(MscError::new(
                ErrorKind::Integrity,
                "symlink cycle detected",
            ));
        }
        let metadata = lookup(path).await?;
        if metadata.kind != ObjectKind::Symlink {
            return Ok((key, metadata));
        }
        if hop == MAX_SYMLINK_HOPS {
            return Err(MscError::new(
                ErrorKind::Integrity,
                "symlink hop limit exceeded",
            ));
        }
        let target = metadata
            .symlink_target
            .ok_or_else(|| MscError::new(ErrorKind::Integrity, "symlink has no target"))?;
        key = key.resolve_link(&target)?;
        path = key.to_string();
    }
    unreachable!("bounded symlink resolution")
}
