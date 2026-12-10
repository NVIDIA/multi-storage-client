# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import math
import os
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import weakref
from datetime import UTC, datetime, timedelta
from typing import Any, TypedDict

from spiffe import WorkloadApiClient

from ..types import Credentials, CredentialsProvider

_PROVIDERS: weakref.WeakSet["SPIFFETokenExchangeCredentialsProvider"] = weakref.WeakSet()


class _SPIFFEOptions(TypedDict):
    token_endpoint: str
    audience: str
    spiffe_audience: str
    socket_path: str | None
    ca_cert: str | None
    timeout: float
    refresh_margin: float


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Token exchange redirects are not supported")


class SPIFFETokenExchangeCredentialsProvider(CredentialsProvider):
    """Exchange local SPIFFE JWT-SVIDs for refreshable OAuth bearer credentials."""

    _inherit_storage_options = False

    def __init__(
        self,
        token_endpoint: str,
        audience: str,
        spiffe_audience: str,
        socket_path: str | None = None,
        ca_cert: str | None = None,
        timeout: float = 45.0,
        refresh_margin: float = 60.0,
    ) -> None:
        """
        Configure an RFC 8693 exchange using the caller's SPIFFE Workload API identity.

        :param token_endpoint: HTTPS URL of the token exchange endpoint. Redirects are refused.
        :param audience: Audience requested for the exchanged access token.
        :param spiffe_audience: Audience of the JWT-SVID accepted by the exchange service.
        :param socket_path: Workload API socket; defaults to ``SPIFFE_ENDPOINT_SOCKET``.
        :param ca_cert: Optional CA bundle for verifying the exchange server's certificate.
        :param timeout: Positive timeout in seconds for each Workload API or HTTPS call.
        :param refresh_margin: Refresh this many seconds early, capped at 20% of token lifetime.
        """
        endpoint = urllib.parse.urlsplit(token_endpoint)
        if (
            endpoint.scheme != "https"
            or not endpoint.hostname
            or endpoint.username
            or endpoint.password
            or endpoint.fragment
        ):
            raise ValueError("token_endpoint must be an HTTPS URL without user information or a fragment")
        if not audience or not spiffe_audience:
            raise ValueError("audience and spiffe_audience must be nonempty")
        if not math.isfinite(timeout) or timeout <= 0 or not math.isfinite(refresh_margin) or refresh_margin < 0:
            raise ValueError("timeout must be positive and refresh_margin must be nonnegative and finite")
        self._options: _SPIFFEOptions = {
            "token_endpoint": token_endpoint,
            "audience": audience,
            "spiffe_audience": spiffe_audience,
            "socket_path": socket_path,
            "ca_cert": ca_cert,
            "timeout": timeout,
            "refresh_margin": refresh_margin,
        }
        self._credentials: Credentials | None = None
        self._refresh_at = 0.0
        self._lock = threading.Lock()
        _PROVIDERS.add(self)

    def get_credentials(self) -> Credentials:
        """Return cached credentials, exchanging a fresh identity when refresh is due."""
        self.refresh_credentials()
        assert self._credentials is not None
        return self._credentials

    def refresh_credentials(self) -> None:
        """Refresh before expiration; concurrent callers share one exchange per process."""
        if time.monotonic() < self._refresh_at:
            return
        with self._lock:
            if time.monotonic() < self._refresh_at:
                return
            options = self._options
            with WorkloadApiClient(socket_path=options["socket_path"], default_timeout=options["timeout"]) as client:
                identity = client.fetch_jwt_svid(audience={options["spiffe_audience"]})
            body = urllib.parse.urlencode(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
                    "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "subject_token": identity.token,
                    "audience": options["audience"],
                }
            ).encode()
            request = urllib.request.Request(
                options["token_endpoint"], data=body, headers={"Content-Type": "application/x-www-form-urlencoded"}
            )
            opener = urllib.request.build_opener(
                urllib.request.HTTPSHandler(context=ssl.create_default_context(cafile=options["ca_cert"])),
                _NoRedirect(),
            )
            started = time.monotonic()
            try:
                with opener.open(request, timeout=options["timeout"]) as response:
                    result = json.load(response)
            except urllib.error.HTTPError as error:
                error.close()
                raise RuntimeError(f"Token exchange failed with HTTP {error.code}") from None
            except (ValueError, UnicodeError):
                raise ValueError("Invalid token exchange response") from None
            try:
                token, lifetime = result["access_token"], float(result["expires_in"])
                if not isinstance(token, str) or not token or result["token_type"].lower() != "bearer":
                    raise ValueError
                if not math.isfinite(lifetime) or lifetime <= 0:
                    raise ValueError
            except (KeyError, TypeError, ValueError, AttributeError):
                raise ValueError("Token exchange requires a bearer access_token and positive expires_in") from None
            remaining = lifetime - (time.monotonic() - started)
            if remaining <= 0:
                raise ValueError("Exchanged token expired before it could be used")
            expiration = datetime.now(UTC) + timedelta(seconds=remaining)
            self._credentials = Credentials(
                access_key="", secret_key="", token=token, expiration=expiration.isoformat()
            )
            self._refresh_at = started + lifetime - min(options["refresh_margin"], lifetime / 5)

    def __getstate__(self) -> dict[str, Any]:
        return dict(self._options)

    def __setstate__(self, state: dict[str, Any]) -> None:
        self.__init__(**state)


def _after_fork() -> None:
    for provider in _PROVIDERS:
        provider._lock = threading.Lock()
        provider._credentials = None
        provider._refresh_at = 0.0


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)
