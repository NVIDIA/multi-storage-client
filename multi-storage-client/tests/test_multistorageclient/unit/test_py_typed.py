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

import importlib.resources
from typing import TYPE_CHECKING, assert_type

# pyright: reportUnnecessaryTypeIgnoreComment=true

if TYPE_CHECKING:
    from multistorageclient.sync.transfer_progress import TransferSnapshot
    from multistorageclient.sync.types import ErrorInfo, OperationBatch, OperationType, QueueLike, ResultMessage
    from multistorageclient.types import ObjectMetadata

    def check_sync_queue_contracts(
        work: QueueLike[OperationBatch],
        results: QueueLike[ResultMessage],
        errors: QueueLike[ErrorInfo | None],
        metadata: ObjectMetadata,
        snapshot: TransferSnapshot,
    ) -> None:
        work.put(OperationBatch(OperationType.ADD, [(metadata, None)]))
        results.put((OperationType.ADD, "file", metadata))
        results.put((OperationType.PROGRESS, "worker", snapshot))
        results.put((OperationType.STOP, None, None))
        errors.put(None)
        assert_type(work.get(), OperationBatch)
        assert_type(results.get(), ResultMessage)
        assert_type(errors.get(), ErrorInfo | None)

        OperationBatch(OperationType.PROGRESS, [])  # type: ignore[ty:invalid-argument-type]
        results.put((OperationType.PROGRESS, "worker", metadata))  # type: ignore[ty:invalid-argument-type]
        results.put((OperationType.SYMLINK, "file", metadata))  # type: ignore[ty:invalid-argument-type]
        results.put((OperationType.STOP, "worker", None))  # type: ignore[ty:invalid-argument-type]
        errors.put(metadata)  # type: ignore[ty:invalid-argument-type]


def test_py_typed_marker_present():
    # PEP 561 marker; without it type checkers ignore the package's inline annotations.
    assert importlib.resources.files("multistorageclient").joinpath("py.typed").is_file()


def test_rust_py_typed_marker_present():
    assert importlib.resources.files("multistorageclient_rust").joinpath("py.typed").is_file()
