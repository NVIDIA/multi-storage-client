# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import logging
import platform
import urllib.request
from threading import Lock, Thread
from typing import Any
from urllib.parse import urlsplit

import multistorageclient

logger = logging.getLogger(__name__)


class UsageReporter:
    """Schedule one best-effort usage ping per process."""

    def __init__(self) -> None:
        self._send_slot = Lock()

    def schedule(self, endpoint: str, labels: dict[str, Any] | None = None) -> None:
        """Start a background send and keep the slot claimed even on failure."""
        if not self._send_slot.acquire(blocking=False):
            return

        if not isinstance(endpoint, str):
            return

        try:
            url = urlsplit(endpoint)
            if url.scheme not in ("http", "https") or not url.hostname or url.username is not None:
                return

            endpoint = url._replace(fragment="").geturl()
            Thread(target=self._send, args=(endpoint, labels), name="msc-usage", daemon=True).start()
        except (RuntimeError, ValueError):
            pass

    @staticmethod
    def _send(endpoint: str, labels: dict[str, Any] | None) -> None:
        try:
            with urllib.request.urlopen(
                urllib.request.Request(
                    endpoint,
                    method="POST",
                    headers={
                        "Content-Type": "application/json",
                    },
                    data=json.dumps(
                        {
                            "python_version": platform.python_version(),
                            "msc_version": multistorageclient.__version__,
                            "labels": labels or {},
                        },
                        allow_nan=False,
                    ).encode("utf-8"),
                ),
                timeout=2.0,
            ) as response:
                if response.status >= 200 and response.status < 300:
                    logger.debug("Usage ping succeeded.")
                else:
                    logger.debug(f"Usage ping failed: {response.status}")
        except Exception:
            logger.debug("Usage ping failed.")


usage_reporter = UsageReporter()
