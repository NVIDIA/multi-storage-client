# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cached byte attribution for read results."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CacheReadResult:
    """Hold returned data and the portions served from cache."""

    data: bytes
    # Half-open offsets into data. None means all bytes came from cache.
    cached_ranges: tuple[tuple[int, int], ...] | None = ()

    @classmethod
    def from_cache(cls, data: bytes) -> "CacheReadResult":
        """Attribute every returned byte to the cache."""
        return cls(data, None)

    def cached_bytes(self, start: int = 0, size: int | None = None) -> int:
        """Return the number of cached bytes in a slice of the result."""
        if self.cached_ranges == ():
            return 0
        if size is None:
            size = len(self.data) if isinstance(self.data, bytes) else memoryview(self.data).nbytes
        if self.cached_ranges is None:
            return size
        end = start + size
        return sum(
            max(0, min(end, cached_end) - max(start, cached_start)) for cached_start, cached_end in self.cached_ranges
        )
