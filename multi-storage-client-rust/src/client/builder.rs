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

use super::{
    StorageClient, StorageClientBuilder,
    backends::{Backends, shutdown_all},
};
use crate::provider::DEFAULT_MEMORY_LIMIT;
use crate::{
    BaseStorageProvider, ErrorKind, MetadataProvider, MetadataProviderRegistry, MscError,
    ProviderBundle, ProviderBundleRegistry, ProviderRegistry, Result, RetryPolicy, StorageBackend,
    config::ResolvedConfig,
};
use std::{collections::BTreeMap, sync::Arc};

pub(super) enum ClientSource {
    Profile {
        config: ResolvedConfig,
        profile: String,
    },
    Provider(Arc<dyn StorageBackend>),
    Bundle(Arc<dyn ProviderBundle>),
}

impl StorageClientBuilder {
    pub(super) fn from_profile(config: ResolvedConfig, profile: String) -> Self {
        Self::new(ClientSource::Profile { config, profile })
    }

    /// Select an application-supplied backend, wrapped with shared provider behavior.
    /// Construction is completed by [`Self::build`]; builder settings apply normally.
    #[must_use]
    pub fn from_provider(provider: Arc<dyn StorageBackend>) -> Self {
        Self::new(ClientSource::Provider(provider))
    }

    /// Use an application-supplied bundle with discovery already completed.
    /// Bundle validation and backend construction run during [`Self::build`].
    #[must_use]
    pub fn from_provider_bundle(bundle: Arc<dyn ProviderBundle>) -> Self {
        Self::new(ClientSource::Bundle(bundle))
    }

    fn new(source: ClientSource) -> Self {
        Self {
            source,
            registry: ProviderRegistry::default(),
            metadata_provider_registry: MetadataProviderRegistry::default(),
            provider_bundle_registry: ProviderBundleRegistry::default(),
            metadata_provider: None,
            retry: None,
            max_in_memory_bytes: DEFAULT_MEMORY_LIMIT,
        }
    }

    /// Supply custom storage factories for configured profiles and bundles.
    /// Register matching tags with the loader when using them in profiles.
    #[must_use]
    pub fn with_provider_registry(mut self, registry: ProviderRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Supply factories for `metadata_provider.type` in a configured profile.
    /// Lookup and initialization take place during [`Self::build`].
    #[must_use]
    pub fn with_metadata_provider_registry(mut self, registry: MetadataProviderRegistry) -> Self {
        self.metadata_provider_registry = registry;
        self
    }

    /// Supply factories for `provider_bundle.type` in configured profiles.
    /// The factory is called during [`Self::build`].
    #[must_use]
    pub fn with_provider_bundle_registry(mut self, registry: ProviderBundleRegistry) -> Self {
        self.provider_bundle_registry = registry;
        self
    }

    /// Use application-supplied logical metadata and path resolution.
    /// This instance takes precedence over the profile's configured metadata provider.
    /// Both bundle entry points reject an explicit metadata override at build time.
    #[must_use]
    pub fn with_metadata_provider(mut self, provider: Arc<dyn MetadataProvider>) -> Self {
        self.metadata_provider = Some(provider);
        self
    }

    /// Override the profile or default operation retry policy.
    ///
    /// # Errors
    /// Returns invalid retry settings before constructing the provider.
    pub fn with_retry_policy(mut self, retry: RetryPolicy) -> Result<Self> {
        retry.validate()?;
        self.retry = Some(retry);
        Ok(self)
    }

    /// Explicitly raise the bounded `read` limit, or use `u64::MAX` to opt out.
    #[must_use]
    pub fn with_max_in_memory_bytes(mut self, maximum: u64) -> Self {
        self.max_in_memory_bytes = maximum;
        self
    }

    /// Construct the physical providers, shared policy, and any configured metadata provider.
    ///
    /// # Errors
    /// Returns configuration, credential or provider construction errors.
    pub async fn build(self) -> Result<StorageClient> {
        let (backends, metadata_provider) = match &self.source {
            ClientSource::Profile { config, profile } => {
                let config = config.profile(profile)?;
                if let Some(bundle) = &config.provider_bundle {
                    config.validate_runtime_support()?;
                    let retry = self.retry.as_ref().unwrap_or(&config.retry);
                    self.validate_bundle_settings(retry)?;
                    let bundle = self.provider_bundle_registry.build(bundle).await?;
                    self.build_bundle(bundle.as_ref(), retry).await?
                } else {
                    let provider = self.registry.build(config).await?;
                    let metadata_provider =
                        match (&self.metadata_provider, &config.metadata_provider) {
                            (None, Some(metadata)) => Some(
                                self.metadata_provider_registry
                                    .build(profile, metadata)
                                    .await?,
                            ),
                            (metadata, _) => metadata.clone(),
                        };
                    (
                        Backends::Single {
                            name: Some(profile.clone()),
                            provider: self.configure(
                                provider,
                                self.retry.clone().unwrap_or_else(|| config.retry.clone()),
                            ),
                        },
                        metadata_provider,
                    )
                }
            }
            ClientSource::Provider(provider) => (
                Backends::Single {
                    name: None,
                    provider: self
                        .configure(provider.clone(), self.retry.clone().unwrap_or_default()),
                },
                self.metadata_provider.clone(),
            ),
            ClientSource::Bundle(bundle) => {
                let retry = self.retry.clone().unwrap_or_default();
                self.validate_bundle_settings(&retry)?;
                self.build_bundle(bundle.as_ref(), &retry).await?
            }
        };
        let metadata_locks = metadata_provider
            .as_ref()
            .map(|_| Arc::new(std::array::from_fn(|_| tokio::sync::Mutex::new(()))));
        Ok(StorageClient {
            backends,
            metadata_provider,
            metadata_locks,
        })
    }

    fn validate_bundle_settings(&self, retry: &RetryPolicy) -> Result<()> {
        retry.validate()?;
        if self.metadata_provider.is_some() {
            return Err(MscError::new(
                ErrorKind::InvalidConfig,
                "a provider bundle cannot be combined with a metadata override",
            ));
        }
        Ok(())
    }

    async fn build_bundle(
        &self,
        bundle: &dyn ProviderBundle,
        retry: &RetryPolicy,
    ) -> Result<(Backends, Option<Arc<dyn MetadataProvider>>)> {
        let backends = bundle.storage_backends();
        if backends.is_empty() {
            return Err(MscError::new(
                ErrorKind::InvalidConfig,
                "provider bundles require at least one backend",
            ));
        }
        if backends
            .keys()
            .any(|name| name.trim().is_empty() || name.chars().any(char::is_control))
        {
            return Err(MscError::new(
                ErrorKind::InvalidConfig,
                "bundle backend names must be nonempty and free of control characters",
            ));
        }
        let metadata_provider = bundle.metadata_provider();
        if backends.len() > 1 && metadata_provider.is_none() {
            return Err(MscError::new(
                ErrorKind::InvalidConfig,
                "multiple bundle backends require a metadata provider",
            ));
        }
        let mut providers = BTreeMap::new();
        for (name, backend) in backends {
            let provider = match self
                .registry
                .build_bundle_backend(backend, retry.clone())
                .await
            {
                Ok(provider) => provider,
                Err(error) => {
                    let _ = shutdown_all(providers.values()).await;
                    return Err(error);
                }
            };
            providers.insert(name.clone(), self.configure(provider, retry.clone()));
        }
        let backends = if providers.len() == 1
            && let Some((name, provider)) = providers.pop_first()
        {
            Backends::Single {
                name: Some(name),
                provider,
            }
        } else {
            Backends::Multiple(Arc::new(providers))
        };
        Ok((backends, metadata_provider))
    }

    fn configure(
        &self,
        provider: Arc<dyn StorageBackend>,
        retry: RetryPolicy,
    ) -> BaseStorageProvider<dyn StorageBackend> {
        BaseStorageProvider::configured(provider, retry, self.max_in_memory_bytes)
    }
}
