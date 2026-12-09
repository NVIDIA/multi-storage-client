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

import enum
import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from ..retry import CircuitBreakerScope
from .types import EventLike

logger = logging.getLogger(__name__)

#: The longest a waiting thread sleeps before it checks the breaker again, in seconds.
POLL_INTERVAL = 1.0


@dataclass(frozen=True)
class CircuitBreakerConfig:
    """
    Settings for the circuit breaker a sync shares across its worker threads and processes.

    Read from the ``sync.circuit_breaker`` section of the MSC config. Every field is optional.
    """

    #: Whether syncs use the circuit breaker.
    enabled: bool = True
    #: Retryable transfer failures in a row, with no success in between, before the breaker opens.
    failure_threshold: int = 5
    #: Seconds the breaker stays open before the first probe. Doubles after each failed probe.
    break_duration: float = 10.0
    #: The longest wait between probes, in seconds.
    max_break_duration: float = 30.0
    #: Seconds the breaker may stay open before the sync fails.
    max_open_duration: float = 900.0

    @staticmethod
    def from_config_dict(config_dict: dict[str, Any] | None) -> "CircuitBreakerConfig":
        """
        Build the settings from a full MSC config dictionary.

        :param config_dict: The resolved MSC config, or ``None`` for the defaults.
        :return: The circuit breaker settings.
        """
        sync_dict = config_dict.get("sync") if isinstance(config_dict, Mapping) else None
        breaker_dict = sync_dict.get("circuit_breaker") if isinstance(sync_dict, Mapping) else None
        return CircuitBreakerConfig(**(breaker_dict or {}))


class CircuitBreakerOpenError(Exception):
    """
    Raised to a sync worker when the circuit breaker gives up on a transfer.
    """


class Decision(enum.Enum):
    """
    What a worker thread may do with its next transfer attempt.
    """

    SEND = "send"
    WAIT = "wait"
    GIVE_UP = "give_up"


class _Value:
    """
    A plain value holder with the same ``value`` attribute as ``multiprocessing.Value``.
    """

    def __init__(self, value: Any):
        self.value = value


@dataclass
class CircuitBreakerState:
    """
    The breaker's state, held in primitives every worker of one sync can see.
    """

    lock: Any
    is_open: Any
    failures: Any
    #: The token of the thread allowed to send while the breaker is open, or 0 for none.
    probe: Any
    opened_at: Any
    next_probe_at: Any
    break_duration: Any
    next_token: Any

    @staticmethod
    def for_threads() -> "CircuitBreakerState":
        """
        State for a sync whose workers are threads of one process.
        """
        return CircuitBreakerState(
            lock=threading.Lock(),
            is_open=_Value(0),
            failures=_Value(0),
            probe=_Value(0),
            opened_at=_Value(0.0),
            next_probe_at=_Value(0.0),
            break_duration=_Value(0.0),
            next_token=_Value(1),
        )

    @staticmethod
    def for_processes(ctx: Any) -> "CircuitBreakerState":
        """
        State in shared memory for a sync whose workers are processes.

        :param ctx: The multiprocessing context the sync starts its worker processes with.
        """
        return CircuitBreakerState(
            lock=ctx.Lock(),
            is_open=ctx.Value("i", 0, lock=False),
            failures=ctx.Value("i", 0, lock=False),
            probe=ctx.Value("q", 0, lock=False),
            opened_at=ctx.Value("d", 0.0, lock=False),
            next_probe_at=ctx.Value("d", 0.0, lock=False),
            break_duration=ctx.Value("d", 0.0, lock=False),
            next_token=ctx.Value("q", 1, lock=False),
        )


class SyncCircuitBreaker:
    """
    A circuit breaker shared by every worker thread and process of one sync.

    While closed, transfers run and retry as usual, and the breaker counts retryable failures in a row. Any success
    resets the count. When the count reaches ``failure_threshold``, or a transfer fails on its last attempt, the
    breaker opens: the first thread that wants to send after ``break_duration`` becomes the probe and is the only
    thread that sends, and every other thread waits. Each failed probe doubles the wait before the next one, up to
    ``max_break_duration``. When a probe succeeds, the breaker closes and every waiting thread resumes. If the breaker
    stays open longer than ``max_open_duration``, the waiting transfers fail with :py:class:`CircuitBreakerOpenError`.
    Failures while the breaker is open don't use the retry attempts of the transfer that hit them, and a transfer's
    last attempt opens the breaker only once.
    """

    def __init__(
        self,
        config: CircuitBreakerConfig,
        state: CircuitBreakerState,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._config = config
        self._state = state
        self._clock = clock

    @staticmethod
    def create(config: CircuitBreakerConfig, ctx: Any = None) -> "SyncCircuitBreaker | None":
        """
        Create the breaker for one sync.

        :param config: The circuit breaker settings.
        :param ctx: The multiprocessing context of the sync's worker processes, or ``None`` when its workers are
            threads of this process.
        :return: The breaker, or ``None`` when the settings disable it.
        """
        if not config.enabled:
            return None
        state = CircuitBreakerState.for_processes(ctx) if ctx is not None else CircuitBreakerState.for_threads()
        return SyncCircuitBreaker(config, state)

    def new_token(self) -> int:
        """
        Return a token that identifies one worker thread to the breaker.
        """
        state = self._state
        with state.lock:
            token = state.next_token.value
            state.next_token.value = token + 1
            return token

    def try_send(self, token: int) -> tuple[Decision, float]:
        """
        Decide whether the thread with ``token`` may send its next transfer attempt now.

        :param token: The thread's token.
        :return: The decision and, for :py:attr:`Decision.WAIT`, how many seconds to wait before asking again.
        """
        state = self._state
        if not state.is_open.value:
            return Decision.SEND, 0.0
        config = self._config
        now = self._clock()
        with state.lock:
            if not state.is_open.value:
                return Decision.SEND, 0.0
            open_left = state.opened_at.value + config.max_open_duration - now
            if open_left <= 0:
                return Decision.GIVE_UP, 0.0
            probe_left = state.next_probe_at.value - now
            if state.probe.value in (0, token):
                if probe_left <= 0:
                    state.probe.value = token
                    return Decision.SEND, 0.0
                return Decision.WAIT, min(probe_left, open_left, POLL_INTERVAL)
            return Decision.WAIT, min(open_left, POLL_INTERVAL)

    def record_failure(self, token: int, last_attempt: bool = False) -> bool:
        """
        Record a retryable transfer failure by the thread with ``token``.

        :param token: The thread's token.
        :param last_attempt: Whether the failed attempt was the transfer's last. The breaker then opens right away,
            so a transfer with fewer attempts than ``failure_threshold`` waits instead of failing.
        :return: Whether the breaker is open, in which case the failure doesn't use one of the transfer's attempts.
        """
        state = self._state
        config = self._config
        now = self._clock()
        with state.lock:
            if state.is_open.value:
                if state.probe.value == token:
                    state.break_duration.value = min(state.break_duration.value * 2, config.max_break_duration)
                    state.next_probe_at.value = now + state.break_duration.value
                    logger.warning(
                        "Sync circuit breaker probe failed after %.0f s open, next probe in %.0f s",
                        now - state.opened_at.value,
                        state.break_duration.value,
                    )
                return True
            state.failures.value += 1
            if state.failures.value < config.failure_threshold and not last_attempt:
                return False
            state.is_open.value = 1
            state.opened_at.value = now
            state.break_duration.value = min(config.break_duration, config.max_break_duration)
            state.next_probe_at.value = now + state.break_duration.value
            state.probe.value = 0
            logger.warning(
                "Sync circuit breaker opened after %d retryable failures in a row%s, pausing transfers and probing in %.0f s",
                state.failures.value,
                ", the last one on a transfer's final attempt" if last_attempt else "",
                state.break_duration.value,
            )
            return True

    def record_success(self, token: int) -> None:
        """
        Record a successful transfer attempt by the thread with ``token``.

        :param token: The thread's token.
        """
        state = self._state
        if not state.is_open.value and state.failures.value == 0:
            return
        now = self._clock()
        with state.lock:
            if not state.is_open.value:
                state.failures.value = 0
                return
            if state.probe.value != token:
                return
            state.is_open.value = 0
            state.failures.value = 0
            state.probe.value = 0
            logger.warning(
                "Sync circuit breaker closed after a successful probe, resuming transfers after %.0f s open",
                now - state.opened_at.value,
            )

    def release(self, token: int) -> None:
        """
        Give up the probe slot if the thread with ``token`` holds it, so another thread can probe.

        :param token: The thread's token.
        """
        state = self._state
        if state.probe.value != token:
            return
        with state.lock:
            if state.probe.value == token:
                state.probe.value = 0

    def wait_to_send(self, token: int, stop_event: EventLike | None = None) -> None:
        """
        Block until the thread with ``token`` may send its next transfer attempt.

        :param token: The thread's token.
        :param stop_event: The sync's shutdown event. Waiting stops when it's set.
        :raises CircuitBreakerOpenError: When the breaker stays open longer than ``max_open_duration``, or the sync
            stops while this thread waits.
        """
        while True:
            decision, wait = self.try_send(token)
            if decision is Decision.SEND:
                return
            if decision is Decision.GIVE_UP:
                raise CircuitBreakerOpenError(
                    f"Sync circuit breaker stayed open for more than {self._config.max_open_duration:.0f} s "
                    "because transfers kept failing with retryable errors"
                )
            if stop_event is None:
                time.sleep(wait)
            elif stop_event.wait(timeout=wait):
                raise CircuitBreakerOpenError("Sync stopped while transfers waited for the circuit breaker to close")

    def scope(self, stop_event: EventLike | None = None) -> "WorkerScope":
        """
        Return the scope one worker thread uses to talk to the breaker.

        :param stop_event: The sync's shutdown event.
        """
        return WorkerScope(self, self.new_token(), stop_event)


@dataclass
class WorkerScope(CircuitBreakerScope):
    """
    One worker thread's view of the sync circuit breaker, used by the retry loop.
    """

    breaker: SyncCircuitBreaker
    token: int
    stop_event: EventLike | None

    def wait_to_send(self) -> None:
        self.breaker.wait_to_send(self.token, self.stop_event)

    def record_failure(self, last_attempt: bool) -> bool:
        return self.breaker.record_failure(self.token, last_attempt)

    def record_success(self) -> None:
        self.breaker.record_success(self.token)

    def release(self) -> None:
        self.breaker.release(self.token)
