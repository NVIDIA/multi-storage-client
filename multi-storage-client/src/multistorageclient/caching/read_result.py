# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Source attribution for bytes returned by the local read cache."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CacheReadResult:
    """Hold returned data and the backend-supplied byte ranges, if the cache was consulted."""

    data: bytes
    # Half-open offsets into data. An empty tuple means all bytes came from cache.
    backend_ranges: tuple[tuple[int, int], ...] | None = None

    @classmethod
    def from_backend(cls, data: bytes) -> "CacheReadResult":
        """Attribute every returned byte to backend storage."""
        return cls(data, ((0, _byte_size(data)),))

    def byte_counts(self, start: int = 0, size: int | None = None) -> tuple[int, int]:
        """Return cache and backend byte counts for a slice of the result."""
        if self.backend_ranges is None:
            return 0, 0
        if size is None:
            size = _byte_size(self.data)
        if not self.backend_ranges:
            return size, 0
        end = start + size
        backend_bytes = sum(
            max(0, min(end, backend_end) - max(start, backend_start))
            for backend_start, backend_end in self.backend_ranges
        )
        return size - backend_bytes, backend_bytes


def _byte_size(data: bytes) -> int:
    return len(data) if isinstance(data, bytes) else memoryview(data).nbytes
