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

//! Application-owned provider bundles supplied directly or selected by configuration.
use super::MetadataProvider;
use crate::{
    ErrorKind, MscError, Result, config::ProviderConfig, credentials::CredentialsProvider,
};
use futures::future::BoxFuture;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

/// A physical backend configuration contributed by a bundle.
pub struct BundleBackend {
    pub(crate) storage: ProviderConfig,
    pub(crate) credentials: Option<Arc<dyn CredentialsProvider>>,
}

impl BundleBackend {
    /// Configure a backend with its standard credentials or custom factory.
    #[must_use]
    pub fn new(storage: ProviderConfig) -> Self {
        Self {
            storage,
            credentials: None,
        }
    }

    /// Supply a source of AWS-compatible credentials for an S3 or s8k backend.
    /// MSC requests credentials lazily and caches them independently per backend
    /// when the source permits [expiry-based caching](CredentialsProvider::cache_by_expiry).
    #[must_use]
    pub fn with_credentials_provider(mut self, credentials: Arc<dyn CredentialsProvider>) -> Self {
        self.credentials = Some(credentials);
        self
    }
}

/// Named physical backends and their shared logical metadata provider.
///
/// Both methods expose already-loaded state. Perform discovery in the async
/// factory or before supplying an instance to the client builder.
pub trait ProviderBundle: Send + Sync {
    /// Return at least one backend. Names must be nonempty, free of control
    /// characters, and match the routes returned by metadata.
    fn storage_backends(&self) -> &BTreeMap<String, BundleBackend>;

    /// Return the logical metadata provider. Bundles with multiple backends
    /// require metadata and expose a read-only namespace.
    fn metadata_provider(&self) -> Option<Arc<dyn MetadataProvider>>;
}

/// Async factory receiving the opaque `provider_bundle.options` mapping.
/// Complete discovery before returning the bundle.
/// Factory errors must omit secrets and raw option values.
pub type ProviderBundleFactory = Arc<
    dyn Fn(BTreeMap<String, Value>) -> BoxFuture<'static, Result<Arc<dyn ProviderBundle>>>
        + Send
        + Sync,
>;

/// Application-owned factories selected by `provider_bundle.type`.
#[derive(Clone, Default)]
pub struct ProviderBundleRegistry {
    factories: BTreeMap<String, ProviderBundleFactory>,
}

impl ProviderBundleRegistry {
    /// Start with an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an async factory for the exact configuration tag.
    ///
    /// # Errors
    /// Returns `InvalidConfig` for an empty or duplicate tag.
    pub fn register(
        &mut self,
        tag: impl Into<String>,
        factory: ProviderBundleFactory,
    ) -> Result<()> {
        let tag = tag.into();
        if tag.trim().is_empty() || self.factories.contains_key(&tag) {
            return Err(MscError::new(
                ErrorKind::InvalidConfig,
                "provider bundle tag must be nonempty and unique",
            ));
        }
        self.factories.insert(tag, factory);
        Ok(())
    }

    pub(crate) async fn build(&self, config: &ProviderConfig) -> Result<Arc<dyn ProviderBundle>> {
        let factory = self.factories.get(&config.provider_type).ok_or_else(|| {
            MscError::new(
                ErrorKind::InvalidConfig,
                "unknown provider_bundle.type. Register the tag through ProviderBundleRegistry",
            )
        })?;
        factory(config.options.clone()).await
    }
}
