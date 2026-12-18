# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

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


def _cache_byte_totals(reader):
    return {
        point.attributes["multistorageclient.cache.source"]: point.value
        for point in _metric_points(reader, "multistorageclient.data_size.sum", unit="By")
        if point.attributes["multistorageclient.provider"] == "cache"
    }


def _cache_lookup_points(reader):
    return [
        point
        for point in _metric_points(reader, "multistorageclient.request.sum", unit="{request}")
        if point.attributes["multistorageclient.provider"] == "cache"
    ]


@pytest.mark.parametrize("cache_metrics_client", [False, True], indirect=True, ids=["sync", "async"])
def test_cache_range_metrics_keep_backend_totals_separate(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    file_size = 3 * 1024**2 - 32
    client.write("data.bin", b"x" * file_size)
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    assert client.read("data.bin", Range(0, 16)) == b"x" * 16
    crossing_range = Range(1024**2 - 8, 16)
    assert client.read("data.bin", crossing_range) == b"x" * 16
    assert client.read("data.bin", crossing_range) == b"x" * 16

    with patch.object(client._cache_manager, "_assemble_result_from_chunks", side_effect=OSError("cache failed")):
        assert client.read("data.bin", crossing_range) == b"x" * 16

    assert client.read("data.bin", Range(file_size - 3, 16)) == b"x" * 3
    with pytest.raises(FileNotFoundError):
        client.read("missing.bin")

    client._storage_provider._shutdown_async_telemetry()
    points = _cache_lookup_points(reader)
    assert {point.attributes["multistorageclient.cache.outcome"]: point.value for point in points} == {
        "hit": 5,
        "miss": 4,
    }
    for point in points:
        assert point.attributes["job"] == "test-job"
        assert point.attributes["multistorageclient.operation"] == "read"
        assert point.attributes["multistorageclient.version"]

    def read_total(name):
        return sum(
            point.value
            for point in _metric_points(reader, name)
            if point.attributes["multistorageclient.operation"] == "read"
            and point.attributes["multistorageclient.provider"] != "cache"
        )

    assert read_total("multistorageclient.request.sum") == 5
    assert read_total("multistorageclient.data_size.sum") == file_size + 16
    assert _cache_byte_totals(reader) == {"cache": 24, "backend": 43}
    for point in _metric_points(reader, "multistorageclient.data_size.sum"):
        assert point.attributes["job"] == "test-job"
        if point.attributes["multistorageclient.provider"] == "cache":
            assert point.attributes["multistorageclient.status"] == "success"
        else:
            assert "multistorageclient.cache.source" not in point.attributes


def test_cache_metrics_for_whole_reads_and_msc_open(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    for key in ("whole.bin", "prefetch.bin", "on-demand.bin"):
        client.write(key, b"contents")
    assert client.read("whole.bin") == b"contents"
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, url.rsplit("/", 1)[-1]))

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

    points = _cache_lookup_points(reader)
    assert {point.attributes["multistorageclient.cache.outcome"]: point.value for point in points} == {
        "hit": 4,
        "miss": 3,
    }
    assert _cache_byte_totals(reader) == {"cache": 20, "backend": 17}


def test_cache_byte_metrics_count_only_binary_data_delivered_after_prefetch(cache_metrics_client, monkeypatch):
    client, reader = cache_metrics_client
    prefix = b"ab\ncd\nef\ngh\n"
    client.write("prefetch.bin", prefix + b"x" * (2 * 1024**2))
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, "prefetch.bin"))

    with msc.open("msc://data/prefetch.bin") as stream:
        assert stream.read(1) == b"a"
        assert stream.readline() == b"b\n"
        assert next(stream) == b"cd\n"
        buffer = bytearray(3)
        assert stream.readinto(buffer) == 3
        assert buffer == b"ef\n"
        assert stream.read(3) == b"gh\n"
    assert _cache_byte_totals(reader) == {"backend": len(prefix)}

    with msc.open("msc://data/prefetch.bin") as stream:
        assert stream.read(4 * 1024) == (prefix + b"x" * (4 * 1024))[: 4 * 1024]
    with msc.open("msc://data/prefetch.bin", mode="r", encoding="utf-8") as stream:
        assert stream.read(8) == prefix.decode()[:8]
    assert _cache_byte_totals(reader) == {"backend": len(prefix), "cache": 4 * 1024}
    points = _cache_lookup_points(reader)
    assert {point.attributes["multistorageclient.cache.outcome"]: point.value for point in points} == {
        "hit": 2,
        "miss": 1,
    }


@pytest.mark.parametrize("direct_object_file", [False, True], ids=["msc-open", "object-file"])
def test_cache_byte_metrics_preserve_source_of_buffered_ranges(cache_metrics_client, monkeypatch, direct_object_file):
    client, reader = cache_metrics_client
    cache_line_size = 1024**2
    content = b"x" * cache_line_size + b"b\nabcdefgh\nxyz"
    client.write("buffered.bin", content)
    monkeypatch.setattr(client.delegate, "_is_posix_file_storage_provider", lambda: False)
    monkeypatch.setattr(shortcuts, "resolve_storage_client", lambda url: (client, "buffered.bin"))
    assert client.read("buffered.bin", Range(0, 1)) == b"x"

    stream = (
        ObjectFile(client, "buffered.bin", prefetch_file=False)
        if direct_object_file
        else msc.open("msc://data/buffered.bin", prefetch_file=False)
    )
    with stream:
        stream.seek(cache_line_size - 3)
        assert stream.readline() == b"xxxb\n"
        assert _cache_byte_totals(reader) == {"cache": 3, "backend": 3}
        assert stream.read(2) == b"ab"
        assert _cache_byte_totals(reader) == {"cache": 3, "backend": 5}
        assert stream.readlines() == [b"cdefgh\n", b"xyz"]
        assert stream.readall() == b""
        assert _cache_byte_totals(reader) == {"cache": 3, "backend": 15}
        assert {
            point.attributes["multistorageclient.cache.outcome"]: point.value for point in _cache_lookup_points(reader)
        } == {"hit": 1, "miss": 2}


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
