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

use crate::{BaseStorageProvider, ErrorKind, MscError, Result, StorageBackend, StorageProvider};
use std::{collections::BTreeMap, sync::Arc};

pub(super) type PhysicalProvider = BaseStorageProvider<dyn StorageBackend>;

#[derive(Clone)]
pub(super) enum Backends {
    Single {
        name: Option<String>,
        provider: PhysicalProvider,
    },
    Multiple(Arc<BTreeMap<String, PhysicalProvider>>),
}

impl Backends {
    pub(super) fn is_multiple(&self) -> bool {
        matches!(self, Self::Multiple(_))
    }

    pub(super) fn single(&self) -> Result<&PhysicalProvider> {
        match self {
            Self::Single { provider, .. } => Ok(provider),
            Self::Multiple(_) => Err(MscError::unsupported(
                "operation requiring a single backend in a multi-backend bundle",
            )),
        }
    }

    pub(super) fn select(&self, route: Option<&str>) -> Result<&PhysicalProvider> {
        match self {
            Self::Single { name, provider } => {
                if route.is_some() && route != name.as_deref() {
                    return Err(MscError::unsupported("routing to another storage profile"));
                }
                Ok(provider)
            }
            Self::Multiple(providers) => {
                route.and_then(|name| providers.get(name)).ok_or_else(|| {
                    MscError::new(
                        ErrorKind::Integrity,
                        "logical object must name a backend in the provider bundle",
                    )
                })
            }
        }
    }

    pub(super) async fn shutdown(&self) -> Result<()> {
        match self {
            Self::Single { provider, .. } => provider.shutdown().await,
            Self::Multiple(providers) => shutdown_all(providers.values()).await,
        }
    }
}

pub(super) async fn shutdown_all(
    providers: impl IntoIterator<Item = &PhysicalProvider>,
) -> Result<()> {
    let mut result = Ok(());
    for provider in providers {
        result = result.and(provider.shutdown().await);
    }
    result
}
