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

from collections import Counter
from typing import Any
from urllib.parse import urlsplit

from jsonschema import validate

SUPPORTED_IMPLICIT_PROFILE_PROTOCOLS = ("s3", "gs", "ais", "file")

EXTENSION_SCHEMA = {
    "type": "object",
    "properties": {
        "type": {"type": "string"},
        "options": {
            "type": "object",
        },
    },
    "required": ["type"],
}

OTEL_SCHEMA = {
    "type": "object",
    "properties": {
        "metrics": {
            "type": "object",
            "properties": {
                "attributes": {"type": "array", "items": EXTENSION_SCHEMA},
                "reader": {
                    "type": "object",
                    "properties": {
                        "options": {
                            "type": "object",
                        },
                    },
                },
                "exporter": EXTENSION_SCHEMA,
            },
        },
    },
    "additionalProperties": False,
}

CACHE_SCHEMA = {
    "type": "object",
    "properties": {
        "size": {
            "type": "string",
            "pattern": "(?i)^[0-9]+[MGT]$",  # Accepts size with M, G suffix
        },
        "size_mb": {"type": "integer"},
        "location": {"type": "string"},
        "check_source_version": {"type": "boolean"},
        "prefetch_file": {"type": "boolean"},
        "cache_line_size": {
            "type": "string",
            "pattern": "(?i)^[0-9]+[MGT]$",  # Accepts size with M, G suffix
        },
        "eviction_policy": {
            "type": "object",
            "properties": {
                "policy": {
                    "type": "string",
                    "enum": [
                        "lru",
                        "mru",
                        "fifo",
                        "random",
                        "no_eviction",
                        "LRU",
                        "MRU",
                        "FIFO",
                        "RANDOM",
                        "NO_EVICTION",
                    ],
                    "default": "lru",
                },
                "refresh_interval": {"type": "integer", "minimum": 1},
                "purge_factor": {"type": "integer", "minimum": 0, "maximum": 100},
            },
        },
        "cache_backend": {  # Optional: If not specified, default cache backend will be used
            "type": "object",
            "properties": {"cache_path": {"type": "string"}},
        },
    },
    "additionalProperties": False,
}


PROFILE_SCHEMA = {
    "type": "object",
    "additionalProperties": {
        "type": "object",
        "properties": {
            "storage_provider": {
                "type": "object",
                "properties": {
                    "type": {
                        "type": "string",
                        "enum": [
                            "ais",
                            "ais_s3",
                            "azure",
                            "file",
                            "gcs",
                            "gcs_s3",
                            "oci",
                            "s3",
                            "s3_cuobject",
                            "s8k",
                            "huggingface",
                        ],
                    },
                    "options": {
                        "type": "object",
                        "properties": {
                            "base_path": {"type": "string", "minLength": 0},
                            "rust_client": {"type": "object"},
                            "rdma": {
                                "type": "object",
                                "properties": {
                                    "multipart_chunksize": {"type": "integer", "minimum": 1, "maximum": 4294967295},
                                },
                            },
                        },
                        "required": ["base_path"],
                    },
                },
                "required": ["type", "options"],
            },
            "replicas": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "replica_profile": {"type": "string"},
                        "read_priority": {"type": "integer", "minimum": 1},
                        "read_only": {"type": "boolean"},
                    },
                    "required": ["replica_profile", "read_priority"],
                },
                "uniqueItems": True,
            },
            "credentials_provider": EXTENSION_SCHEMA,
            "metadata_provider": EXTENSION_SCHEMA,
            "provider_bundle": EXTENSION_SCHEMA,
            "autocommit": {
                "type": "object",
                "properties": {
                    "interval_minutes": {"type": "number", "minimum": 0},
                    "at_exit": {"type": "boolean"},
                },
                "additionalProperties": False,
            },
            "comment": {"type": "string"},
            "caching_enabled": {"type": "boolean", "default": False},
            "storage_provider_profiles": {
                "type": "array",
                "items": {"type": "string"},
                "minItems": 1,
                "description": "List of child profile names for multi-location storage.",
            },
        },
        "oneOf": [
            {
                "required": ["storage_provider"],
            },
            {
                "required": ["provider_bundle"],
            },
            {
                "required": ["storage_provider_profiles", "metadata_provider"],
            },
        ],
    },
    "propertyNames": {
        "pattern": "^(__filesystem__|[^_].*)$",  # Profile names must not start with an underscore to prevent collision with implicit profiles, except for __filesystem__
    },
}

# Schema for the path_mapping section
PATH_MAPPING_SCHEMA = {
    "type": "object",
    "additionalProperties": {"type": "string", "pattern": "^msc://[^/]+/$"},
    "propertyNames": {"pattern": "^(/|[a-z][a-z0-9+.-]*://)[^/].*/$"},
}

# Schema for the posix section (FUSE mount configuration)
POSIX_SCHEMA = {
    "type": "object",
    "properties": {
        "mountname": {
            "type": "string",
            "description": "FUSE mount name that shows up in commands like mount(1) and df(1)",
        },
        "mountpoint": {
            "type": "string",
            "description": "File system path where the FUSE mount will be created",
            "pattern": "^/([^/\0]+/)*[^/\0]*$",  # Valid absolute path: starts with /, no null chars, no double slashes
            "default": "/mnt",
        },
        "allow_other": {
            "type": "boolean",
            "description": "Allows users other than the one launching the tool to see the mountpoint",
            "default": False,
        },
        "auto_sighup_interval": {
            "type": "integer",
            "minimum": 0,
            "description": "Time in seconds between config re-reads (defaults to 0 requiring an actual SIGHUP)",
            "default": 0,
        },
    },
    "additionalProperties": False,
}

SYNC_SCHEMA = {
    "type": "object",
    "properties": {
        "circuit_breaker": {
            "type": "object",
            "properties": {
                "enabled": {
                    "type": "boolean",
                    "description": "Whether syncs pause every transfer and probe with one when transfers keep failing",
                    "default": True,
                },
                "failure_threshold": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Retryable transfer failures in a row, with no success in between, before the breaker opens",
                    "default": 5,
                },
                "break_duration": {
                    "type": "number",
                    "exclusiveMinimum": 0,
                    "description": "Seconds the breaker stays open before the first probe, doubling after each failed probe",
                    "default": 10,
                },
                "max_break_duration": {
                    "type": "number",
                    "exclusiveMinimum": 0,
                    "description": "Longest wait between probes, in seconds",
                    "default": 30,
                },
                "max_open_duration": {
                    "type": "number",
                    "exclusiveMinimum": 0,
                    "description": "Seconds the breaker may stay open before the sync fails",
                    "default": 900,
                },
            },
            "additionalProperties": False,
        },
    },
    "additionalProperties": False,
}

CONFIG_SCHEMA = {
    "type": "object",
    "properties": {
        "include": {
            "type": "array",
            "items": {"type": "string"},
            "description": "List of config file paths to include and merge (no nesting allowed)",
        },
        "experimental_features": {
            "type": "object",
            "properties": {},
            "additionalProperties": False,
        },
        "profiles": PROFILE_SCHEMA,
        "cache": CACHE_SCHEMA,
        "opentelemetry": OTEL_SCHEMA,
        "path_mapping": PATH_MAPPING_SCHEMA,
        "url_resolvers": {
            "type": "object",
            "propertyNames": {"pattern": "^[a-z][a-z0-9+.-]*$"},
            "additionalProperties": {
                **EXTENSION_SCHEMA,
                "additionalProperties": False,
            },
        },
        "posix": POSIX_SCHEMA,
        "sync": SYNC_SCHEMA,
    },
    "additionalProperties": False,
}

BENCHMARK_SCHEMA = {
    "type": "object",
    "properties": {
        "processes": {"type": "array", "items": {"type": "integer"}},
        "threads": {"type": "array", "items": {"type": "integer"}},
        "test_object_sizes": {"type": "object", "additionalProperties": {"type": "integer"}},
    },
    "additionalProperties": False,
}


def _reject_deprecated_cache_keys(config_dict: dict[str, Any]) -> None:
    cache_config = config_dict.get("cache")
    if isinstance(cache_config, dict) and "use_etag" in cache_config:
        raise ValueError("cache.use_etag is no longer supported. Use cache.check_source_version instead.")


def validate_config(config_dict: dict[str, Any]) -> None:
    _reject_deprecated_cache_keys(config_dict)

    try:
        validate(instance=config_dict, schema=CONFIG_SCHEMA)
    except Exception as e:
        raise RuntimeError("Failed to validate the config file", e)

    schemes = config_dict.get("url_resolvers", {}).keys()
    if schemes:
        reserved = schemes & {"msc", *SUPPORTED_IMPLICIT_PROFILE_PROTOCOLS}
        if reserved:
            raise ValueError(f"Cannot register URL resolver for reserved scheme {min(reserved)!r}")
        mapped = schemes & {urlsplit(source).scheme for source in config_dict.get("path_mapping", {})}
        if mapped:
            raise ValueError(f"URL resolver and path mapping both registered for scheme {min(mapped)!r}")

    # Custom validation: ensure replica_profile uniqueness within each profile's replicas
    profiles = config_dict.get("profiles", {})
    for profile in profiles.values():
        replicas = profile.get("replicas", [])
        replica_profiles = [r.get("replica_profile") for r in replicas]
        counter = Counter(replica_profiles)
        duplicates = [rp for rp, count in counter.items() if count > 1]
        if duplicates:
            raise ValueError(f"Duplicate replica entry for profile '{duplicates[0]}'")
