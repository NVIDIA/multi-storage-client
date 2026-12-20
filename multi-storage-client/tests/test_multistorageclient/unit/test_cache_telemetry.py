# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

from unittest.mock import patch

import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader

import multistorageclient as msc
from multistorageclient import StorageClient, shortcuts
from multistorageclient.config import StorageClientConfig
from multistorageclient.file import ObjectFile
from multistorageclient.telemetry import Telemetry
from multistorageclient.types import Range
from test_multistorageclient.unit.utils import tempdatastore


@pytest.fixture
def cache_metrics_client(tmp_path, monkeypatch, request):
    reader = InMemoryMetricReader()
    meter_provider = MeterProvider(metric_readers=[reader])
    telemetry = Telemetry()
    monkeypatch.setattr(telemetry, "meter_provider", lambda config: meter_provider)
    try:
        with tempdatastore.TemporaryPOSIXDirectory() as origin:
            config = {
                "profiles": {"data": origin.profile_config_dict() | {"caching_enabled": True}},
                "cache": {
                    "size": "10M",
                    "cache_line_size": "1M",
                    "location": str(tmp_path),
                    "check_source_version": False,
                },
                "opentelemetry": {
                    "metrics": {
                        "reader": {"async": getattr(request, "param", False)},
                        "attributes": [{"type": "static", "options": {"attributes": {"job": "test-job"}}}],
                    },
                },
            }
            client = StorageClient(
                StorageClientConfig.from_dict(config, profile="data", telemetry_provider=lambda: telemetry)
            )
            yield client, reader
    finally:
        meter_provider.shutdown()


def _metric_points(reader, name, unit=None):
    return [
        point
        for resource in reader.get_metrics_data().resource_metrics
        for scope in resource.scope_metrics
        for metric in scope.metrics
        if metric.name == name and (unit is None or metric.unit == unit)
        for point in metric.data.data_points
    ]


def _cache_totals(reader):
    totals = []
    for name, unit in (("request", "{request}"), ("data_size", "By")):
        points = [
            point
            for point in _metric_points(reader, f"multistorageclient.{name}.sum", unit)
            if point.attributes["multistorageclient.provider"] == "cache"
        ]
        for point in points:
            assert point.attributes["multistorageclient.operation"] == "read"
            assert point.attributes["multistorageclient.version"]
            assert point.attributes["job"] == "test-job"
            assert "multistorageclient.cache.outcome" not in point.attributes
            assert "multistorageclient.cache.source" not in point.attributes
            if name == "data_size":
                assert point.attributes["multistorageclient.status"] == "success"
            assert point.value > 0
        totals.append(sum(point.value for point in points))
    return tuple(totals)


@pytest.mark.parametrize("cache_metrics_client", [False, True], indirect=True, ids=["sync", "async"])
def test_cache_range_metrics_keep_backend_totals_separate(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    file_size = 3 * 1024**2 - 32
    client.write("data.bin", b"x" * file_size)
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    assert client.read("data.bin", Range(0, 16)) == b"x" * 16
    crossing_range = Range(1024**2 - 6 * 1024, 8 * 1024)
    provider = client._storage_provider
    with patch.object(provider, "_record_cache_read", wraps=provider._record_cache_read) as record:
        assert client.read("data.bin", crossing_range) == b"x" * crossing_range.size
        record.assert_called_once_with(6 * 1024)
    assert client.read("data.bin", crossing_range) == b"x" * crossing_range.size

    with patch.object(client._cache_manager, "_assemble_result_from_chunks", side_effect=OSError("cache failed")):
        assert client.read("data.bin", crossing_range) == b"x" * crossing_range.size

    assert client.read("data.bin", Range(file_size - 3, 16)) == b"x" * 3
    with pytest.raises(FileNotFoundError):
        client.read("missing.bin")

    provider._shutdown_async_telemetry()
    assert _cache_totals(reader) == (2, 14 * 1024)

    def read_total(name):
        return sum(
            point.value
            for point in _metric_points(reader, name)
            if point.attributes["multistorageclient.operation"] == "read"
            and point.attributes["multistorageclient.provider"] != "cache"
        )

    assert read_total("multistorageclient.request.sum") == 5
    assert read_total("multistorageclient.data_size.sum") == file_size + crossing_range.size


def test_cache_metrics_for_whole_reads_and_msc_open(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    for key in ("whole.bin", "prefetch.bin", "on-demand.bin"):
        client.write(key, b"contents")
    assert client.read("whole.bin") == b"contents"
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, url.rsplit("/", 1)[-1]))
    client.write("empty.bin", b"")
    assert client.read("empty.bin") == client.read("empty.bin") == b""
    assert _cache_totals(reader) == (0, 0)

    for _ in range(2):
        assert client.read("whole.bin") == b"contents"
        with msc.open("msc://data/prefetch.bin") as stream:
            assert stream.read(1) == b"c"
            assert stream.readall() == b"ontents"
    assert client.read("whole.bin", Range(2, 3)) == b"nte"
    with msc.open("msc://data/on-demand.bin", prefetch_file=False) as stream:
        assert stream.read(0) == b""
        assert stream.read(1) == b"c"
        assert stream.read(1) == b"o"
    with msc.open("msc://data/prefetch.bin", disable_read_cache=True) as stream:
        assert stream.read() == b"contents"

    assert _cache_totals(reader) == (5, 20)


def test_cache_byte_metrics_count_only_binary_data_delivered_after_prefetch(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    prefix = b"ab\ncd\nef\ngh\n"
    content = prefix + b"x" * (2 * 1024**2)
    client.write("prefetch.bin", content)
    client.write("unused.bin", content)
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, url.rsplit("/", 1)[-1]))

    with msc.open("msc://data/unused.bin") as stream:
        assert stream.seek(0) == 0
    with msc.open("msc://data/prefetch.bin") as stream:
        assert stream.read(4 * 1024) == content[: 4 * 1024]
    assert _cache_totals(reader) == (0, 0)

    with msc.open("msc://data/prefetch.bin") as stream:
        assert stream.read(0) == b""
        assert stream.read(1) == b"a"
        assert stream.readline() == b"b\n"
        assert next(stream) == b"cd\n"
        buffer = bytearray(3)
        assert stream.readinto(buffer) == 3
        assert buffer == b"ef\n"
        assert stream.read(3) == b"gh\n"
    assert _cache_totals(reader) == (5, len(prefix))

    with msc.open("msc://data/prefetch.bin") as stream:
        assert stream.read(4 * 1024) == content[: 4 * 1024]
    with msc.open("msc://data/prefetch.bin", mode="r", encoding="utf-8") as stream:
        assert stream.read(8) == prefix.decode()[:8]
    assert _cache_totals(reader) == (6, len(prefix) + 4 * 1024)


@pytest.mark.parametrize("direct_object_file", [False, True], ids=["msc-open", "object-file"])
def test_cache_byte_metrics_preserve_source_of_buffered_ranges(cache_metrics_client, monkeypatch, direct_object_file):
    client, reader = cache_metrics_client
    cache_line_size = 1024**2
    content = b"x" * cache_line_size + b"b\nabcdefgh\nxyz"
    client.write("buffered.bin", content)
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, "buffered.bin"))
    assert client.read("buffered.bin", Range(0, 1)) == b"x"
    assert _cache_totals(reader) == (0, 0)

    stream = (
        ObjectFile(client, "buffered.bin", prefetch_file=False)
        if direct_object_file
        else msc.open("msc://data/buffered.bin", prefetch_file=False)
    )
    with stream:
        stream.seek(cache_line_size - 3)
        assert stream.readline() == b"xxxb\n"
        assert _cache_totals(reader) == (1, 3)
        assert stream.read(2) == b"ab"
        assert _cache_totals(reader) == (1, 3)
        assert stream.readlines() == [b"cdefgh\n", b"xyz"]
        assert stream.readall() == b""
        assert _cache_totals(reader) == (1, 3)

        stream.seek(cache_line_size - 3)
        assert stream.readlines() == [b"xxxb\n", b"abcdefgh\n", b"xyz"]
        assert _cache_totals(reader) == (2, 3 + len(content[cache_line_size - 3 :]))


def test_cache_metric_failure_does_not_fail_read(cache_metrics_client, monkeypatch):
    client, _ = cache_metrics_client
    client.write("data.bin", b"contents")
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    assert client.read("data.bin") == b"contents"
    counter = client._storage_provider._metric_counters[Telemetry.CounterName.REQUEST_SUM]
    with patch.object(counter, "add", side_effect=BrokenPipeError) as record:
        assert client.read("data.bin") == b"contents"
        record.assert_called_once()
    counter = client._storage_provider._metric_counters[Telemetry.CounterName.DATA_SIZE_SUM]
    with patch.object(counter, "add", side_effect=BrokenPipeError) as record:
        assert client.read("data.bin") == b"contents"
        record.assert_called_once()
