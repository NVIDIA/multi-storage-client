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

import io
import logging
import os
import tempfile
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import IO, Any, TypeVar

from aistore.sdk import Client, RetryConfig
from aistore.sdk.authn import AuthNClient
from aistore.sdk.errors import AISError
from aistore.sdk.obj.content_iterator import ParallelBuffer
from dateutil.parser import parse as dateutil_parser
from requests import PreparedRequest
from requests.auth import AuthBase
from requests.exceptions import ChunkedEncodingError, ConnectionError, HTTPError, ReadTimeout
from urllib3.util import Retry

from ..constants import DEFAULT_READ_TIMEOUT
from ..telemetry import Telemetry
from ..types import (
    AWARE_DATETIME_MIN,
    Credentials,
    CredentialsProvider,
    ObjectMetadata,
    Range,
    SuffixRange,
    SymlinkHandling,
)
from ..utils import safe_makedirs, split_path, validate_attributes
from .base import BaseStorageProvider, _translate_iterator_errors

_T = TypeVar("_T")

PROVIDER = "ais"
DEFAULT_PAGE_SIZE = 1000
DOWNLOAD_CHUNK_SIZE = 1024 * 1024
DOWNLOAD_ATTEMPTS = 6

logger = logging.getLogger(__name__)


class _RefreshingAISAuth(AuthBase):
    def __init__(self, credentials_provider: CredentialsProvider) -> None:
        self._credentials_provider = credentials_provider

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        try:
            self._credentials_provider.refresh_credentials()
            token = self._credentials_provider.get_credentials().token
            if not token:
                raise ValueError("AIStore bearer token is missing")
        except Exception as error:
            raise RuntimeError("Failed to refresh AIStore credentials") from error
        request.headers["Authorization"] = f"Bearer {token}"
        return request


class StaticAISCredentialProvider(CredentialsProvider):
    """
    A concrete implementation of the :py:class:`multistorageclient.types.CredentialsProvider` that provides static AIStore credentials.
    """

    _username: str | None
    _password: str | None
    _authn_endpoint: str | None
    _token: str | None
    _skip_verify: bool
    _ca_cert: str | None

    def __init__(
        self,
        username: str | None = None,
        password: str | None = None,
        authn_endpoint: str | None = None,
        token: str | None = None,
        skip_verify: bool = True,
        ca_cert: str | None = None,
    ):
        """
        Initializes the :py:class:`StaticAISCredentialProvider` with the given credentials.

        :param username: The username for the AIStore authentication.
        :param password: The password for the AIStore authentication.
        :param authn_endpoint: The AIStore authentication endpoint.
        :param token: The AIStore authentication token. This is used for authentication if username,
            password and authn_endpoint are not provided.
        :param skip_verify: If true, skip SSL certificate verification.
        :param ca_cert: Path to a CA certificate file for SSL verification.
        """
        self._username = username
        self._password = password
        self._authn_endpoint = authn_endpoint
        self._token = token
        self._skip_verify = skip_verify
        self._ca_cert = ca_cert

    def get_credentials(self) -> Credentials:
        if self._username and self._password and self._authn_endpoint:
            authn_client = AuthNClient(self._authn_endpoint, self._skip_verify, self._ca_cert)
            self._token = authn_client.login(self._username, self._password)
        return Credentials(token=self._token, access_key="", secret_key="", expiration=None)

    def refresh_credentials(self) -> None:
        pass


class AIStoreStorageProvider(BaseStorageProvider):
    """
    A concrete implementation of the :py:class:`multistorageclient.types.StorageProvider` for interacting with NVIDIA AIStore.
    """

    def __init__(
        self,
        endpoint: str = os.getenv("AIS_ENDPOINT", ""),
        provider: str = PROVIDER,
        skip_verify: bool = True,
        ca_cert: str | None = None,
        timeout: float | tuple[float, float] | None = None,
        retry: dict[str, Any] | None = None,
        base_path: str = "",
        credentials_provider: CredentialsProvider | None = None,
        config_dict: dict[str, Any] | None = None,
        telemetry_provider: Callable[[], Telemetry] | None = None,
        **kwargs: Any,
    ) -> None:
        """
        AIStore client for managing buckets, objects, and ETL jobs.

        :param endpoint: The AIStore endpoint.
        :param skip_verify: Whether to skip SSL certificate verification.
        :param ca_cert: Path to a CA certificate file for SSL verification.
        :param timeout: Request timeout in seconds; a single float
            for both connect/read timeouts (e.g., ``5.0``), a tuple for separate connect/read
            timeouts (e.g., ``(3.0, 10.0)``), or ``None`` (default) to use ``DEFAULT_READ_TIMEOUT`` (60 seconds).
        :param retry: ``urllib3.util.Retry`` parameters. Applied as the ``http_retry`` of the client's
            ``aistore.sdk.RetryConfig`` (the network-level retry defaults are preserved).
        :param base_path: The root prefix path within the bucket where all operations will be scoped.
        :param credentials_provider: The provider to retrieve AIStore credentials.
        :param config_dict: Resolved MSC config.
        :param telemetry_provider: A function that provides a telemetry instance.
        """
        super().__init__(
            base_path=base_path,
            provider_name=PROVIDER,
            config_dict=config_dict,
            telemetry_provider=telemetry_provider,
        )

        # https://aistore.nvidia.com/docs/python-sdk#client.Client
        retry_config = None
        if retry is not None:
            retry_config = RetryConfig.default()
            retry_config.http_retry = Retry(**retry)
        token = None
        self._refreshing_auth: _RefreshingAISAuth | None = None
        if timeout is None:
            timeout = float(DEFAULT_READ_TIMEOUT)
        if credentials_provider:
            credentials = credentials_provider.get_credentials()
            token = credentials.token
            if credentials.expiration is not None:
                self._refreshing_auth = _RefreshingAISAuth(credentials_provider)
            self.client = Client(
                endpoint=endpoint,
                retry_config=retry_config,
                skip_verify=skip_verify,
                ca_cert=ca_cert,
                timeout=timeout,
                token=token,
            )
        else:
            self.client = Client(
                endpoint=endpoint, retry_config=retry_config, timeout=timeout, skip_verify=skip_verify, ca_cert=ca_cert
            )
        self.provider = provider

    def _translate_errors(
        self,
        func: Callable[[], _T],
        operation: str,
        bucket: str,
        key: str,
    ) -> _T:
        """
        Translates errors like timeouts and client errors.

        :param func: The function that performs the actual object storage operation.
        :param operation: The type of operation being performed (e.g., ``PUT``, ``GET``, ``DELETE``).
        :param bucket: The name of the object storage bucket involved in the operation.
        :param key: The key of the object within the object storage bucket.

        :return: The result of the object storage operation, typically the return value of the `func` callable.
        """

        if self._refreshing_auth is not None:
            self.client.bucket(bucket).client.session_manager.session.auth = self._refreshing_auth
        try:
            return func()
        except AISError as error:
            status_code = error.status_code
            if status_code == 404:
                raise FileNotFoundError(f"Object {bucket}/{key} does not exist.")  # pylint: disable=raise-missing-from
            error_info = f"status_code: {status_code}, message: {error.message}"
            raise RuntimeError(f"Failed to {operation} object(s) at {bucket}/{key}. {error_info}") from error
        except HTTPError as error:
            if error.response is not None and error.response.status_code == 404:
                raise FileNotFoundError(f"Object {bucket}/{key} does not exist.")  # pylint: disable=raise-missing-from
            else:
                raise RuntimeError(
                    f"Failed to {operation} object(s) at {bucket}/{key}, error type: {type(error).__name__}"
                ) from error
        except Exception as error:
            raise RuntimeError(
                f"Failed to {operation} object(s) at {bucket}/{key}, error type: {type(error).__name__}, error: {error}"
            ) from error

    def _put_object(
        self,
        path: str,
        body: bytes,
        if_match: str | None = None,
        if_none_match: str | None = None,
        attributes: dict[str, str] | None = None,
    ) -> int:
        # ais does not support if_match and if_none_match
        bucket, key = split_path(path)

        def _invoke_api() -> int:
            obj = self.client.bucket(bucket, self.provider).object(obj_name=key)
            validated_attributes = validate_attributes(attributes)
            writer = obj.get_writer()
            writer.put_content(body)
            if validated_attributes:
                writer.set_custom_props(custom_metadata=validated_attributes, replace_existing=True)

            return len(body)

        return self._translate_errors(_invoke_api, operation="PUT", bucket=bucket, key=key)

    def _supports_suffix_range(self) -> bool:
        return True

    def _get_object(self, path: str, byte_range: Range | SuffixRange | None = None) -> bytes:
        bucket, key = split_path(path)
        if isinstance(byte_range, SuffixRange):
            bytes_range = f"bytes=-{byte_range.size}"
        elif byte_range:
            bytes_range = f"bytes={byte_range.offset}-{byte_range.offset + byte_range.size - 1}"
        else:
            bytes_range = None

        def _invoke_api() -> bytes:
            obj = self.client.bucket(bucket, self.provider).object(obj_name=key)
            if byte_range:
                reader = obj.get_reader(byte_range=bytes_range)  # pyright: ignore [reportArgumentType]
            else:
                reader = obj.get_reader()
            content = reader.read_all()
            if isinstance(content, bytes):
                return content
            elif isinstance(content, ParallelBuffer):
                try:
                    return content.tobytes()
                finally:
                    content.close()
            else:
                raise TypeError(f"Unexpected read_all() return type: {type(content)}")

        if isinstance(byte_range, SuffixRange):
            suffix_size = byte_range.size

            def _invoke_suffix_api() -> bytes | None:
                try:
                    data = _invoke_api()
                except (AISError, HTTPError) as error:
                    # Raised for empty objects (e.g. MSC symlinks).
                    if isinstance(error, AISError):
                        status_code = error.status_code
                    else:
                        status_code = error.response.status_code if error.response is not None else None
                    if status_code == 416:
                        return None
                    raise
                # Servers may ignore the range and return the whole object.
                return data[-suffix_size:]

            return self._get_object_suffix(
                path,
                byte_range,
                lambda: self._translate_errors(_invoke_suffix_api, operation="GET", bucket=bucket, key=key),
            )

        return self._translate_errors(_invoke_api, operation="GET", bucket=bucket, key=key)

    def _copy_object(self, src_path: str, dest_path: str) -> int:
        src_bucket, src_key = split_path(src_path)
        dest_bucket, dest_key = split_path(dest_path)

        def _invoke_api() -> int:
            src_obj = self.client.bucket(bck_name=src_bucket, provider=self.provider).object(obj_name=src_key)
            dest_obj = self.client.bucket(bck_name=dest_bucket, provider=self.provider).object(obj_name=dest_key)

            # Get source size before copying
            src_props = src_obj.head()

            # Server-side copy (preserves custom metadata automatically)
            src_obj.copy(to_obj=dest_obj)

            return int(src_props.size)

        return self._translate_errors(
            _invoke_api, operation="COPY", bucket=f"{src_bucket}->{dest_bucket}", key=f"{src_key}->{dest_key}"
        )

    def _delete_object(self, path: str, if_match: str | None = None) -> None:
        bucket, key = split_path(path)

        def _invoke_api() -> None:
            obj = self.client.bucket(bucket, self.provider).object(obj_name=key)
            # AIS doesn't support if-match deletion, so we implement a fallback mechanism
            if if_match:
                raise NotImplementedError("AIStore does not support if-match deletion")
            # Perform deletion
            obj.delete()

        return self._translate_errors(_invoke_api, operation="DELETE", bucket=bucket, key=key)

    def _is_dir(self, path: str) -> bool:
        # Ensure the path ends with '/' to mimic a directory
        path = self._append_delimiter(path)

        bucket, prefix = split_path(path)

        def _invoke_api() -> bool:
            # List objects with the given prefix (limit to 1 for efficiency)
            objects = self.client.bucket(bck_name=bucket, provider=self.provider).list_objects_iter(
                prefix=prefix, page_size=1
            )
            # Check if there are any objects with this prefix
            return any(True for _ in objects)

        return self._translate_errors(_invoke_api, operation="LIST", bucket=bucket, key=prefix)

    def _make_symlink(self, path: str, target: str) -> None:
        bucket, key = split_path(path)
        target_bucket, target_key = split_path(target)
        if bucket != target_bucket:
            raise ValueError(f"Cannot create cross-bucket symlink: '{bucket}' -> '{target_bucket}'.")
        relative_target = ObjectMetadata.encode_symlink_target(key, target_key)

        def _invoke_api() -> None:
            obj = self.client.bucket(bucket, self.provider).object(obj_name=key)
            writer = obj.get_writer()
            writer.put_content(b"")
            writer.set_custom_props(custom_metadata={"msc-symlink-target": relative_target}, replace_existing=True)

        self._translate_errors(_invoke_api, operation="PUT", bucket=bucket, key=key)

    def _get_object_metadata(self, path: str, strict: bool = True) -> ObjectMetadata:
        bucket, key = split_path(path)
        if path.endswith("/") or (bucket and not key):
            # If path ends with "/" or empty key name is provided, then assume it's a "directory",
            # which metadata is not guaranteed to exist for cases such as
            # "virtual prefix" that was never explicitly created.
            if self._is_dir(path):
                return ObjectMetadata(
                    key=path,
                    type="directory",
                    content_length=0,
                    last_modified=AWARE_DATETIME_MIN,
                )
            else:
                raise FileNotFoundError(f"Directory {path} does not exist.")
        else:

            def _invoke_api() -> ObjectMetadata:
                obj = self.client.bucket(bck_name=bucket, provider=self.provider).object(obj_name=key)
                try:
                    props = obj.head(props="size,atime,checksum,custom")

                    # The access time is not always present in the response.
                    if props.access_time:
                        last_modified = datetime.fromtimestamp(int(props.access_time) / 1e9).astimezone(UTC)
                    else:
                        last_modified = AWARE_DATETIME_MIN

                    user_metadata = props.custom_metadata
                    symlink_target = user_metadata.get("msc-symlink-target") if user_metadata else None
                    return ObjectMetadata(
                        key=key,
                        content_length=props.size,
                        last_modified=last_modified,
                        etag=props.checksum_value,
                        metadata=user_metadata,
                        symlink_target=symlink_target,
                    )
                except (AISError, HTTPError) as e:
                    # Check if this might be a virtual directory (prefix with objects under it)
                    status_code = None
                    if isinstance(e, AISError):
                        status_code = e.status_code
                    elif isinstance(e, HTTPError) and e.response is not None:
                        status_code = e.response.status_code

                    if status_code == 404 and self._is_dir(path):
                        return ObjectMetadata(
                            key=path + "/",
                            type="directory",
                            content_length=0,
                            last_modified=AWARE_DATETIME_MIN,
                        )
                    # Re-raise to be handled by _translate_errors
                    raise

            return self._translate_errors(_invoke_api, operation="HEAD", bucket=bucket, key=key)

    def _list_objects(
        self,
        path: str,
        start_after: str | None = None,
        end_at: str | None = None,
        include_directories: bool = False,
        symlink_handling: SymlinkHandling = SymlinkHandling.FOLLOW,
    ) -> Iterator[ObjectMetadata]:
        bucket, prefix = split_path(path)

        # Get the prefix of the start_after and end_at paths relative to the bucket.
        if start_after:
            _, start_after = split_path(start_after)
        if end_at:
            _, end_at = split_path(end_at)

        def _invoke_api() -> Iterator[ObjectMetadata]:
            # AIS has no start key option like other object stores.
            all_objects = self.client.bucket(bck_name=bucket, provider=self.provider).list_objects_iter(
                prefix=prefix, props="name,size,atime,checksum,cone", page_size=DEFAULT_PAGE_SIZE
            )

            # Assume AIS guarantees lexicographical order.
            for bucket_entry in all_objects:
                obj = bucket_entry.object
                key = obj.name
                props = bucket_entry.generate_object_props()

                # The access time is not always present in the response.
                if props.access_time:
                    last_modified = dateutil_parser(props.access_time).astimezone(UTC)
                else:
                    last_modified = AWARE_DATETIME_MIN

                if (start_after is None or start_after < key) and (end_at is None or key <= end_at):
                    yield ObjectMetadata(
                        key=key, content_length=int(props.size), last_modified=last_modified, etag=props.checksum_value
                    )
                elif end_at is not None and end_at < key:
                    return

        return _translate_iterator_errors(
            _invoke_api(), lambda f: self._translate_errors(f, operation="LIST", bucket=bucket, key=prefix)
        )

    def _upload_file(self, remote_path: str, f: str | IO, attributes: dict[str, str] | None = None) -> int:
        file_size: int = 0

        if isinstance(f, str):
            with open(f, "rb") as fp:
                body = fp.read()
                file_size = len(body)
                self._put_object(remote_path, body, attributes=attributes)
        else:
            if isinstance(f, io.StringIO):
                body = f.read().encode("utf-8")
                file_size = len(body)
                self._put_object(remote_path, body, attributes=attributes)
            else:
                body = f.read()
                file_size = len(body)
                self._put_object(remote_path, body, attributes=attributes)

        return file_size

    def _download_to_staging_file(self, remote_path: str, staged: IO[bytes]) -> None:
        """Stream an object to a seekable staging file, restarting interrupted transfers."""
        bucket, key = split_path(remote_path)

        def _invoke_api() -> None:
            obj = self.client.bucket(bucket, self.provider).object(obj_name=key)
            reader = obj.get_reader()
            original_version: tuple[str, str, str] | None = None
            for attempt in range(DOWNLOAD_ATTEMPTS):
                with reader.stream() as response:
                    attributes = reader.attributes
                    version = (attributes.obj_version, attributes.checksum_value, attributes.etag)
                    if original_version is None:
                        original_version = version
                    elif any(before and before != after for before, after in zip(original_version, version)):
                        raise ValueError("AIStore object changed during download")

                    try:
                        for chunk in response.iter_content(chunk_size=DOWNLOAD_CHUNK_SIZE):
                            staged.write(chunk)
                    except (ChunkedEncodingError, ConnectionError, ReadTimeout):
                        if attempt == DOWNLOAD_ATTEMPTS - 1:
                            raise
                    else:
                        return

                # A new GET starts at byte zero and cannot append another object's bytes.
                staged.seek(0)
                staged.truncate()

        self._translate_errors(_invoke_api, operation="GET", bucket=bucket, key=key)

    def _download_file(self, remote_path: str, f: str | IO, metadata: ObjectMetadata | None = None) -> int:
        if metadata is None:
            metadata = self._get_object_metadata(remote_path)

        if isinstance(f, str):
            directory = os.path.dirname(f) or "."
            safe_makedirs(directory)
            if os.path.islink(f):
                try:
                    f = os.path.realpath(f, strict=True)
                except FileNotFoundError:
                    f = os.path.realpath(f)
                directory = os.path.dirname(f)

            temp_file_path: str | None = None
            try:
                with tempfile.NamedTemporaryFile(mode="wb", delete=False, dir=directory, prefix=".") as staged:
                    temp_file_path = staged.name
                    self._download_to_staging_file(remote_path, staged)
                os.rename(src=temp_file_path, dst=f)
                temp_file_path = None
            finally:
                if temp_file_path is not None:
                    try:
                        os.unlink(temp_file_path)
                    except FileNotFoundError:
                        pass
                    except OSError as error:
                        logger.warning("Could not remove temporary file %s: %s", temp_file_path, error)
        else:
            if isinstance(f, io.StringIO):
                f.write(self._get_object(remote_path).decode("utf-8"))
            else:
                f.write(self._get_object(remote_path))

        return metadata.content_length
