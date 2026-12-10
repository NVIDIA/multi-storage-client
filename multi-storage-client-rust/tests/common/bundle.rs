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

//! Shared fixtures for provider bundle integration tests.
use multi_storage_client::{
    BundleBackend, ConfigLoader, ErrorKind, ListOptions, MetadataProvider, MetadataStream,
    MscError, ObjectKind, ObjectMetadata, ObjectPath, ProviderBundle, ProviderBundleRegistry,
    ResolvedPath, ResolvedPathState, Result, StorageClient, StorageClientBuilder,
    config::ProviderConfig,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, sync::Arc};

pub(crate) struct RoutingMetadata(BTreeMap<ObjectPath, (ObjectMetadata, ResolvedPath)>);

impl RoutingMetadata {
    pub(crate) fn new(routes: &[(&str, Option<&str>, &str)]) -> Self {
        let mut metadata = Self(BTreeMap::new());
        for &(key, backend, physical) in routes {
            metadata.insert(
                ObjectMetadata::file(ObjectPath::new(key).unwrap(), 4),
                backend,
                physical,
            );
        }
        metadata
    }

    pub(crate) fn insert(&mut self, entry: ObjectMetadata, backend: Option<&str>, physical: &str) {
        let route = ResolvedPath {
            physical_path: ObjectPath::new(physical).unwrap(),
            state: ResolvedPathState::Exists,
            profile: backend.map(str::to_owned),
        };
        self.0.insert(entry.key.clone(), (entry, route));
    }
}

#[async_trait::async_trait]
impl MetadataProvider for RoutingMetadata {
    async fn list_objects(&self, options: ListOptions) -> Result<MetadataStream> {
        let entries = self
            .0
            .values()
            .filter(|(entry, _)| options.include_directories || entry.kind != ObjectKind::Directory)
            .map(|(entry, _)| Ok(entry.clone()))
            .collect::<Vec<_>>();
        Ok(Box::pin(futures::stream::iter(entries)))
    }

    async fn get_object_metadata(
        &self,
        path: &str,
        _include_pending: bool,
    ) -> Result<ObjectMetadata> {
        self.0
            .get(&ObjectPath::new(path)?)
            .map(|(entry, _)| entry.clone())
            .ok_or_else(|| MscError::new(ErrorKind::NotFound, "key not in test catalog"))
    }

    async fn glob(&self, _pattern: &str, _filter: Option<&str>) -> Result<Vec<ObjectPath>> {
        Err(MscError::unsupported("test glob"))
    }

    async fn realpath(&self, path: &str) -> Result<ResolvedPath> {
        Ok(self
            .0
            .get(&ObjectPath::new(path)?)
            .map(|(_, route)| route.clone())
            .unwrap_or(ResolvedPath {
                physical_path: ObjectPath::default(),
                state: if path == "deleted" {
                    ResolvedPathState::Deleted
                } else {
                    ResolvedPathState::Untracked
                },
                profile: None,
            }))
    }

    fn is_writable(&self) -> bool {
        true
    }

    async fn commit_updates(&self) -> Result<()> {
        Ok(())
    }
}

pub(crate) fn backend(tag: &str, options: Value) -> BundleBackend {
    BundleBackend::new(ProviderConfig {
        provider_type: tag.into(),
        options: serde_json::from_value(options).unwrap(),
    })
}

pub(crate) struct TestBundle {
    backends: BTreeMap<String, BundleBackend>,
    metadata: Option<Arc<dyn MetadataProvider>>,
}

impl TestBundle {
    pub(crate) fn new(
        backends: BTreeMap<String, BundleBackend>,
        metadata: Option<Arc<dyn MetadataProvider>>,
    ) -> Self {
        Self { backends, metadata }
    }
}

impl ProviderBundle for TestBundle {
    fn storage_backends(&self) -> &BTreeMap<String, BundleBackend> {
        &self.backends
    }

    fn metadata_provider(&self) -> Option<Arc<dyn MetadataProvider>> {
        self.metadata.clone()
    }
}

pub(crate) fn builder(
    path: &Path,
    factory: impl Fn() -> TestBundle + Send + Sync + 'static,
) -> StorageClientBuilder {
    std::fs::write(
        path,
        json!({"profiles":{"dataset":{"provider_bundle":{
            "type":"test.CatalogBundle","options":{"catalog_id":"example"}
        }}}})
        .to_string(),
    )
    .unwrap();
    let config = ConfigLoader::new()
        .with_explicit_paths([path])
        .load()
        .unwrap();
    let mut registry = ProviderBundleRegistry::new();
    registry
        .register(
            "test.CatalogBundle",
            Arc::new(move |options| {
                assert_eq!(
                    options,
                    BTreeMap::from([("catalog_id".into(), json!("example"))])
                );
                let bundle: Arc<dyn ProviderBundle> = Arc::new(factory());
                Box::pin(async move { Ok(bundle) })
            }),
        )
        .unwrap();
    StorageClient::builder(config, "dataset").with_provider_bundle_registry(registry)
}
