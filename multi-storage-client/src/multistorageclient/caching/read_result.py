# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Source attribution for bytes returned by the local read cache."""

from dataclasses import dataclass
from enum import Enum


class CacheReadOutcome(Enum):
    """Classify a read by how much of the result came from the local cache."""

    HIT = "hit"
    PARTIAL_HIT = "partial_hit"
    MISS = "miss"


@dataclass(frozen=True, slots=True)
class CacheReadResult:
    """Hold returned data and its cache outcome.

    For a mixed read, backend ranges are half-open byte offsets into the returned data.
    """

    data: bytes
    outcome: CacheReadOutcome | None = None
    backend_ranges: tuple[tuple[int, int], ...] = ()

    def byte_counts(self, start: int = 0, size: int | None = None) -> tuple[int, int]:
        """Return cache and backend byte counts for a slice of the result."""
        if self.outcome is None:
            return 0, 0
        if size is None:
            size = len(self.data) if isinstance(self.data, bytes) else memoryview(self.data).nbytes
        if self.outcome is CacheReadOutcome.HIT:
            return size, 0
        if self.outcome is CacheReadOutcome.MISS:
            return 0, size
        end = start + size
        backend_bytes = sum(
            max(0, min(end, backend_end) - max(start, backend_start))
            for backend_start, backend_end in self.backend_ranges
        )
        return size - backend_bytes, backend_bytes
