# SPDX-FileCopyrightText: Copyright (c) 2024 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import importlib
import logging
from typing import Any

from .manifest_metadata import ManifestMetadataProvider
from .posix_file import PosixFileStorageProvider

# Dictionary to hold lazy imported classes
_imports: dict[str, Any] = {}

logger = logging.getLogger(__name__)


def __getattr__(name: str) -> Any:
    """Lazily import attributes when accessed."""
    if name in _imports:
        return _imports[name]

    # Map class names to their respective modules
    module_map = {
        # Azure
        "AzureBlobStorageProvider": ".azure",
        "StaticAzureCredentialsProvider": ".azure",
        "DefaultAzureCredentialsProvider": ".azure",
        # GCS
        "GoogleStorageProvider": ".gcs",
        "GoogleIdentityPoolCredentialsProvider": ".gcs",
        "GoogleServiceAccountCredentialsProvider": ".gcs",
        "GoogleS3StorageProvider": ".gcs_s3",
        # Oracle
        "OracleStorageProvider": ".oci",
        # S3
        "S3StorageProvider": ".s3",
        "StaticS3CredentialsProvider": ".s3",
        "S3CuObjectStorageProvider": ".s3_cuobject",
        # S8K
        "S8KStorageProvider": ".s8k",
        # AIS
        "AIStoreStorageProvider": ".ais",
        "AIStoreS3StorageProvider": ".ais_s3",
        "StaticAISCredentialProvider": ".ais",
        # HuggingFace
        "HuggingFaceStorageProvider": ".huggingface",
        "HuggingFaceCredentialsProvider": ".huggingface",
        # File-based credentials
        "FileBasedCredentialsProvider": ".file_credentials",
        "SPIFFETokenExchangeCredentialsProvider": ".spiffe",
    }

    if name in module_map:
        module_name = module_map[name]
        try:
            module = importlib.import_module(module_name, package=__package__)
            obj = getattr(module, name)
            _imports[name] = obj
            return obj
        except ModuleNotFoundError:
            # Map modules to their pip package requirements
            package_map = {
                ".azure": ["azure-storage-blob"],
                ".gcs": ["google-cloud-storage"],
                ".gcs_s3": ["boto3"],
                ".oci": ["oci"],
                ".s3": ["boto3"],
                ".s3_cuobject": ["boto3"],
                ".s8k": ["boto3"],
                ".ais": ["aistore"],
                ".ais_s3": ["boto3", "aistore"],
                ".huggingface": ["huggingface"],
                ".spiffe": ["spiffe"],
            }

            required_packages = ",".join(package_map.get(module_name, [module_name.lstrip(".")]))

            # Map modules to their provider name
            provider_name = {
                ".azure": "Azure Blob Storage",
                ".gcs": "Google Cloud Storage",
                ".gcs_s3": "Google Cloud Storage with S3 API",
                ".oci": "Oracle Cloud Infrastructure",
                ".s3": "Amazon S3 or other S3-compatible storage",
                ".s3_cuobject": "S3-over-RDMA (NVIDIA cuObject)",
                ".s8k": "S8K storage",
                ".ais": "NVIDIA AIStore",
                ".ais_s3": "NVIDIA AIStore with S3 API",
                ".huggingface": "HuggingFace Hub",
            }.get(module_name, "this storage provider")

            # Write a helpful message to stderr
            logger.error(
                "\n".join(
                    [
                        "",
                        f"Accessing {provider_name} requires additional dependencies.",
                        "To use this storage provider, please install the optional dependency:",
                        "",
                        f"    pip install multi-storage-client[{required_packages}]",
                        "",
                    ]
                )
            )
            # Re-raise the original exception
            raise

    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "ManifestMetadataProvider",
    "PosixFileStorageProvider",
]
