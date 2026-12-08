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

import contextlib
import contextvars
import logging
import random
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from functools import wraps
from typing import Any

from .types import BatchTransferError, BatchTransferFailure, RetryableError

logger = logging.getLogger(__name__)


@dataclass
class _RetryDecision:
    """
    Result of classifying an exception raised by a retried operation.
    """

    retryable: bool
    error: Exception
    message: str
    log_non_retryable: bool = True


class CircuitBreakerScope(ABC):
    """
    One thread's view of a circuit breaker that the retry loop consults around each attempt.
    """

    @abstractmethod
    def wait_to_send(self) -> None:
        """
        Block until the thread may send its next attempt.
        """

    @abstractmethod
    def record_failure(self, last_attempt: bool) -> bool:
        """
        Record a retryable failure.

        :param last_attempt: Whether the failed attempt was the operation's last, so the breaker should open now
            rather than let the operation fail.
        :return: Whether the breaker is open, in which case the failure doesn't use an attempt.
        """

    @abstractmethod
    def record_success(self) -> None:
        """
        Record a successful attempt.
        """

    @abstractmethod
    def release(self) -> None:
        """
        Called when the retry loop ends without a success, so the breaker can hand the thread's probe slot to another.
        """


_circuit_breaker_scope: contextvars.ContextVar[CircuitBreakerScope | None] = contextvars.ContextVar(
    "msc_circuit_breaker_scope", default=None
)


@contextlib.contextmanager
def use_circuit_breaker(scope: CircuitBreakerScope | None) -> Iterator[None]:
    """
    Make retried operations in the current thread consult ``scope``.

    :param scope: The thread's circuit breaker scope, or ``None`` for no circuit breaker.
    """
    reset_token = _circuit_breaker_scope.set(scope)
    try:
        yield
    finally:
        _circuit_breaker_scope.reset(reset_token)


def sleep_before_retry(retry_config: Any, attempt: int) -> None:
    """
    Sleep before the next retry attempt using MSC exponential backoff and jitter.

    :param retry_config: Retry configuration with delay and backoff multiplier fields.
    :param attempt: Zero-based retry attempt that just failed.
    """
    delay = retry_config.delay * (retry_config.backoff_multiplier**attempt)
    delay += random.uniform(0, 1)
    time.sleep(delay)


def _run_with_retry(
    operation_name: str,
    retry_config: Any,
    call: Callable[[], Any],
    classify_error: Callable[[Exception], _RetryDecision],
) -> Any:
    """
    Run an operation with the common MSC retry loop.

    :param operation_name: Name used in retry log messages.
    :param retry_config: Retry configuration. If ``None``, the operation is called once.
    :param call: Callable that performs one operation attempt.
    :param classify_error: Callable that maps a raised exception to a retry decision.
    :return: The value returned by ``call``.

    When the current thread runs inside :py:func:`use_circuit_breaker`, each attempt waits for the circuit breaker
    first, and a retryable failure while the breaker is open doesn't use an attempt.
    :raises Exception: The final classified exception when the operation is not retryable or attempts are exhausted.
    """
    attempts = retry_config.attempts if retry_config is not None else 1
    breaker = _circuit_breaker_scope.get() if retry_config is not None else None
    attempt = 0
    opened_breaker = False
    last_error: Exception | None = None
    try:
        while True:
            if breaker is not None:
                try:
                    breaker.wait_to_send()
                except Exception as wait_error:
                    # The breaker gives up without an error of its own, so report the failure that kept it open.
                    if last_error is not None and wait_error.__cause__ is None:
                        raise wait_error from last_error
                    raise
            try:
                result = call()
            except Exception as e:
                decision = classify_error(e)
                last_error = decision.error
                if not decision.retryable:
                    if decision.log_non_retryable:
                        logger.error("Non-retryable error occurred for %s: %s", operation_name, decision.error)
                    raise decision.error

                if retry_config is None:
                    raise decision.error

                # A last attempt opens the breaker once instead of failing, so an operation fails only after
                # another full set of attempts or after the breaker gives up.
                last_attempt = attempt >= attempts - 1 and not opened_breaker
                if breaker is not None and breaker.record_failure(last_attempt):
                    opened_breaker = opened_breaker or last_attempt
                    logger.warning(
                        "Attempt failed for %s while the circuit breaker is open: %s", operation_name, decision.message
                    )
                    continue

                logger.warning("Attempt %d failed for %s: %s", attempt + 1, operation_name, decision.message)
                if attempt < attempts - 1:
                    sleep_before_retry(retry_config, attempt)
                    attempt += 1
                else:
                    logger.error("All retry attempts failed for %s", operation_name)
                    raise decision.error
            else:
                if breaker is not None:
                    breaker.record_success()
                return result
    finally:
        if breaker is not None:
            breaker.release()


def retry(func: Callable) -> Callable:
    """
    Decorator to retry a function call if a retryable error is raised.

    The decorated method must be on an object with an optional ``_retry_config``
    attribute. Only :py:class:`multistorageclient.types.RetryableError` is
    retried; other exceptions are raised immediately.
    """

    @wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        storage_client_instance = args[0]
        retry_config = getattr(storage_client_instance, "_retry_config", None)

        def _classify_error(error: Exception) -> _RetryDecision:
            if isinstance(error, RetryableError):
                return _RetryDecision(retryable=True, error=error, message=str(error))
            if isinstance(error, FileNotFoundError):
                # FileNotFoundError is expected in many scenarios (e.g., zarr probing for metadata files)
                # Log at debug level to avoid cluttering logs with expected 404s
                logger.debug("File not found for %s: %s", func.__name__, error)
                return _RetryDecision(
                    retryable=False,
                    error=error,
                    message=str(error),
                    log_non_retryable=False,
                )
            return _RetryDecision(retryable=False, error=error, message=str(error))

        return _run_with_retry(
            operation_name=func.__name__,
            retry_config=retry_config,
            call=lambda: func(*args, **kwargs),
            classify_error=_classify_error,
        )

    return wrapper


def batch_retry(func: Callable | None = None, *, operation_name: str | None = None) -> Callable:
    """
    Decorator to retry batch operations that raise BatchTransferError with item-level failures.

    The decorated method must accept an ``indices`` argument that identifies the
    original item indices to attempt. On retry, only indices associated with
    retryable item failures are attempted again.

    :param func: Decorated batch method when used as ``@batch_retry``.
    :param operation_name: Optional operation name to use in retry log messages.
    :return: Decorated batch method.
    """

    def decorator(batch_func: Callable) -> Callable:
        @wraps(batch_func)
        def wrapper(
            storage_client_instance: Any,
            indices: Sequence[int],
            *args: Any,
            **kwargs: Any,
        ) -> Any:
            retry_config = getattr(storage_client_instance, "_retry_config", None)
            pending_indices = list(indices)
            name = operation_name or batch_func.__name__

            def _call_batch() -> Any:
                return batch_func(storage_client_instance, pending_indices, *args, **kwargs)

            def _classify_error(error: Exception) -> _RetryDecision:
                nonlocal pending_indices
                if isinstance(error, BatchTransferError):
                    batch_error, failed_indices = _remap_batch_transfer_error(error, pending_indices)

                    if any(not isinstance(failure.error, RetryableError) for failure in batch_error.failures):
                        return _RetryDecision(
                            retryable=False,
                            error=batch_error,
                            message=str(batch_error),
                        )

                    pending_indices = failed_indices
                    return _RetryDecision(
                        retryable=True,
                        error=batch_error,
                        message=f"{len(batch_error.failures)} item(s) failed",
                    )
                if isinstance(error, RetryableError):
                    return _RetryDecision(retryable=True, error=error, message=str(error))
                return _RetryDecision(retryable=False, error=error, message=str(error))

            return _run_with_retry(
                operation_name=name,
                retry_config=retry_config,
                call=_call_batch,
                classify_error=_classify_error,
            )

        return wrapper

    if func is not None:
        return decorator(func)
    return decorator


def _remap_batch_transfer_error(
    error: BatchTransferError, pending_indices: Sequence[int]
) -> tuple[BatchTransferError, list[int]]:
    """
    Convert failed subset-relative indices back to the original batch indices.

    :param error: Batch error raised by a provider call for the current pending subset.
    :param pending_indices: Original batch indices included in the provider call.
    :return: A remapped batch error and the original indices that failed.
    """
    remapped_failures: list[BatchTransferFailure] = []
    failed_indices: list[int] = []
    for failure in error.failures:
        original_index = pending_indices[failure.index]
        failed_indices.append(original_index)
        remapped_failures.append(
            BatchTransferFailure(
                index=original_index,
                source_path=failure.source_path,
                destination_path=failure.destination_path,
                error=failure.error,
            )
        )
    return BatchTransferError(remapped_failures), failed_indices
