#
# Copyright (C) 2020 Radim Rehurek <radim@rare-technologies.com>
# Copyright (C) 2020 Nicolas Mitchell <ncls.mitchell@gmail.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
"""Implements file-like objects for reading and writing to/from Azure Blob Storage."""

from __future__ import annotations

import base64
import io
import logging
import urllib.parse
from typing import TYPE_CHECKING, Any, NotRequired, TypedDict, cast

import smart_open.bytebuffer
import smart_open.constants
import smart_open.utils

try:
    import azure.core
    import azure.core.exceptions
    import azure.storage.blob
except ImportError:
    MISSING_DEPS = True

if TYPE_CHECKING:
    from types import TracebackType
    from typing import IO

    from _typeshed import ReadableBuffer

    from smart_open._typing import TransportParams

    _AzureClient = (
        azure.storage.blob.BlobServiceClient
        | azure.storage.blob.ContainerClient
        | azure.storage.blob.BlobClient
    )

logger = logging.getLogger(__name__)

_BINARY_TYPES = (bytes, bytearray, memoryview)
"""Allowed binary buffer types for writing to the underlying Azure Blob Storage stream"""

SCHEMES = ("azure", "wasb", "wasbs", "abfs", "abfss")
"""Supported schemes for Azure Blob Storage, the last four use the URI format of Hadoop"""

_DEFAULT_MIN_PART_SIZE = 64 * 1024**2
"""Default minimum part size for Azure Cloud Storage multipart uploads is 64MB"""

DEFAULT_BUFFER_SIZE = 4 * 1024**2
"""Default buffer size for working with Azure Blob Storage is 256MB
https://docs.microsoft.com/en-us/rest/api/storageservices/understanding-block-blobs--append-blobs--and-page-blobs
"""

DEFAULT_MAX_CONCURRENCY = 1
"""Default number of parallel connections with which to download."""


class _AzureUri(TypedDict):
    scheme: str
    container_id: str
    blob_id: str
    account_host: NotRequired[str | None]


def parse_uri(uri_as_string: str) -> _AzureUri:
    """Parse an Azure URI into its container, blob and optional account host."""
    sr = smart_open.utils.safe_urlsplit(uri_as_string)
    assert sr.scheme in SCHEMES  # noqa: S101  # internal precondition; misuse should crash loudly
    blob_id = sr.path.removeprefix("/")

    if sr.scheme == "azure":
        # https://docs.microsoft.com/en-us/rest/api/storageservices/working-with-the-root-container
        container_id, blob_id = (sr.netloc, blob_id) if blob_id else ("$root", sr.netloc)
        return {"scheme": sr.scheme, "container_id": container_id, "blob_id": blob_id}

    container_id, at, account_host = sr.netloc.partition("@")
    if not (container_id and blob_id) or (at and not account_host):
        msg = f"invalid Azure URI, expected {sr.scheme}://container@account_host/path: {uri_as_string!r}"
        raise ValueError(msg)
    return {
        "scheme": sr.scheme,
        "container_id": container_id,
        "blob_id": blob_id,
        "account_host": account_host.lower() or None,
    }


def _check_account(parsed_uri: _AzureUri, client: _AzureClient) -> None:
    """Refuse a client for another account than the one in the URI, or without TLS for a secure scheme."""
    endpoint = urllib.parse.urlsplit(client.url)
    if parsed_uri["scheme"] in ("wasbs", "abfss") and endpoint.scheme != "https":
        msg = f"{parsed_uri['scheme']}:// requires a client with an https URL"
        raise ValueError(msg)
    # the dfs endpoint serves the same account as the blob endpoint, which the client uses
    host = (parsed_uri.get("account_host") or "").replace(".dfs.", ".blob.", 1)
    if host and host != endpoint.hostname:
        msg = f"client for {endpoint.hostname!r} doesn't match account {host!r} in the URI"
        raise ValueError(msg)


def open_uri(uri: str, mode: str, transport_params: TransportParams) -> io.BufferedIOBase:
    """Open an Azure Blob Storage URI using the given mode and transport params."""
    parsed_uri = parse_uri(uri)
    kwargs = smart_open.utils.check_kwargs(open, transport_params)
    if parsed_uri["scheme"] != "azure" and kwargs.get("client"):
        _check_account(parsed_uri, kwargs["client"])
    return open(parsed_uri["container_id"], parsed_uri["blob_id"], mode, **kwargs)


def open(  # noqa: PLR0913  # legacy public API; refactor in a dedicated PR
    container_id: str,
    blob_id: str,
    mode: str,
    client: _AzureClient | None = None,
    blob_kwargs: dict[str, Any] | None = None,
    buffer_size: int = DEFAULT_BUFFER_SIZE,
    min_part_size: int = _DEFAULT_MIN_PART_SIZE,
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
) -> io.BufferedIOBase:
    """Open an Azure Blob Storage blob for reading or writing.

    Args:
        container_id: The name of the container this object resides in.
        blob_id: The name of the blob within the bucket.
        mode: The mode for opening the object.  Must be either "rb", "wb", or "ab".
        client: The Azure Blob Storage client to use when working with
            azure-storage-blob. May be a BlobServiceClient, ContainerClient, or
            BlobClient.
        blob_kwargs: Additional parameters to pass to
            ``BlobClient.commit_block_list`` (for "wb") or
            ``BlobClient.upload_blob`` (for "ab"). For writing only.
        buffer_size: The buffer size to use when performing I/O. For reading only.
        min_part_size: The minimum part size for multipart uploads. For writing
            only.
        max_concurrency: The number of parallel connections with which to
            download. For reading only.

    Returns:
        A file-like object for reading from or writing to the blob.

    Raises:
        ValueError: If no client is provided.
        NotImplementedError: If the requested mode is not supported.

    Note:
        Reading on without a seek returns a single version of the blob, and raises
        `azure.core.exceptions.ResourceModifiedError` when the blob changed in between.
        A seek reads the current version, like on S3. Append blobs are not checked between the requests,
        because their existing bytes never change.
    """
    if not client:
        msg = "you must specify the client to connect to Azure"
        raise ValueError(msg)

    if mode == smart_open.constants.READ_BINARY:
        return Reader(
            container_id,
            blob_id,
            client,
            buffer_size=buffer_size,
            max_concurrency=max_concurrency,
        )
    if mode == smart_open.constants.WRITE_BINARY:
        return Writer(container_id, blob_id, client, blob_kwargs=blob_kwargs, min_part_size=min_part_size)
    if mode == smart_open.constants.APPEND_BINARY:
        return AppendWriter(
            container_id, blob_id, client, blob_kwargs=blob_kwargs, min_part_size=min_part_size
        )
    msg = f"Azure Blob Storage support for mode {mode!r} not implemented"
    raise NotImplementedError(msg)


def _get_blob_client(
    client: _AzureClient,
    container: str,
    blob: str,
) -> azure.storage.blob.BlobClient:
    """Return an Azure BlobClient for the given container and blob."""
    obj: Any = client
    if hasattr(obj, "get_container_client"):
        obj = obj.get_container_client(container)

    if hasattr(obj, "container_name") and obj.container_name != container:
        msg = f"Client for {obj.container_name!r} doesn't match container {container!r}"
        raise ValueError(msg)

    if hasattr(obj, "get_blob_client"):
        obj = obj.get_blob_client(blob)
    elif obj.blob_name != blob:
        msg = f"Client for {obj.blob_name!r} doesn't match blob {blob!r}"
        raise ValueError(msg)

    return cast("azure.storage.blob.BlobClient", obj)


class _RawReader:
    """Read an Azure Blob Storage file."""

    def __init__(self, blob: azure.storage.blob.BlobClient, size: int, concurrency: int) -> None:
        self._blob = blob
        self.size = size
        self.position = 0
        self.failed = False
        self._concurrency = concurrency
        self._precondition: dict[str, Any] = {}

    def seek(self, position: int) -> int:
        """Seek to the specified position (byte offset) in the Azure Blob Storage blob.

        Args:
            position: The byte offset from the beginning of the blob.

        Returns:
            The position after seeking.
        """
        self.position = position
        self.failed = False
        self._precondition = {}
        return self.position

    def read(self, size: int = -1) -> bytes:
        if self.position >= self.size:
            return b""
        self.failed = True  # until the download succeeds
        binary = self._download_blob_chunk(size)
        self.failed = False
        self.position += len(binary)
        return binary

    def _download_blob_chunk(self, size: int) -> bytes:
        if self.size == self.position:
            #
            # When reading, we can't seek to the first byte of an empty file.
            # Similarly, we can't seek past the last byte.  Do nothing here.
            #
            return b""
        #
        # By default the SDK decodes each range by the Content-Encoding of the blob, but our size and
        # offsets count stored bytes.  Decompression happens at the filename layer.
        #
        stream = self._blob.download_blob(
            offset=self.position,
            length=None if size == -1 else size,
            max_concurrency=self._concurrency,
            decompress=False,
            **self._precondition,
        )
        logger.debug("reading with a max concurrency of %d", self._concurrency)
        data = cast("bytes", stream.readall())
        #
        # Every download is a separate request, while S3 reads on from one response body. So the first one
        # after a seek takes the current version, and the next ones require it: a blob replaced in between
        # fails with 412 instead of mixing versions. The existing bytes of an append blob never change.
        #
        if not self._precondition:
            properties = stream.properties
            *_, self.size = smart_open.utils.parse_content_range(cast("str", properties.content_range))
            if properties.blob_type != azure.storage.blob.BlobType.APPENDBLOB:
                self._precondition = {
                    "etag": properties.etag,
                    "match_condition": azure.core.MatchConditions.IfNotModified,
                }
        return data


class Reader(io.BufferedIOBase):
    """Reads bytes from Azure Blob Storage.

    Implements the io.BufferedIOBase interface of the standard library.

    Args:
        container: The name of the container the blob resides in.
        blob: The name of the blob within the container.
        client: The Azure Blob Storage client. May be a BlobServiceClient,
            ContainerClient, or BlobClient.
        buffer_size: The buffer size to use when performing I/O.
        max_concurrency: The number of parallel connections with which to
            download.

    Raises:
        azure.core.exceptions.ResourceNotFoundError: Raised when the blob to read
            from does not exist.
    """

    name: str
    _blob: azure.storage.blob.BlobClient | None = None  # so `closed` works if __init__ fails and __del__ runs

    def __init__(
        self,
        container: str,
        blob: str,
        client: _AzureClient,
        buffer_size: int = DEFAULT_BUFFER_SIZE,
        *,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    ) -> None:
        self._container_name = container
        self._blob_name = blob

        self._blob = _get_blob_client(client, container, blob)

        if self._blob is None:
            msg = f"blob {blob} not found in {container}"
            raise azure.core.exceptions.ResourceNotFoundError(msg)
        properties = self._blob.get_blob_properties()
        content_settings = properties.get("content_settings")
        # for the warning in compression_wrapper
        self.content_encoding = content_settings and content_settings.content_encoding

        self._raw_reader: _RawReader | None = _RawReader(
            self._blob, properties.get("size", 0), max_concurrency
        )
        self._position = 0
        self._current_part = smart_open.bytebuffer.ByteBuffer(buffer_size)

    #
    # Override some methods from io.IOBase.
    #
    def close(self) -> None:
        """Flush and close this stream."""
        logger.debug("close: called")
        if not self.closed:
            self._blob = None
            self._raw_reader = None

    @property
    def closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._blob is None

    def readable(self) -> bool:
        """Return True if the stream can be read from."""
        return True

    def seekable(self) -> bool:
        """Return True; we support `seek` but not `truncate`."""
        return True

    #
    # io.BufferedIOBase methods.
    #
    def seek(self, offset: int, whence: int = smart_open.constants.WHENCE_START) -> int:
        """Seek to the specified position.

        Args:
            offset: The offset in bytes.
            whence: Where the offset is from.

        Returns:
            The position after seeking.

        Raises:
            ValueError: If ``whence`` is not one of the accepted values.
        """
        logger.debug("seeking to offset: %r whence: %r", offset, whence)
        self._checkClosed()
        if whence not in smart_open.constants.WHENCE_CHOICES:
            msg = f"invalid whence {whence}, expected one of {smart_open.constants.WHENCE_CHOICES!r}"
            raise ValueError(msg)

        raw_reader = self._raw_reader
        assert raw_reader is not None  # noqa: S101  # set in __init__, cleared only on close

        # Azure has no range for the last n bytes, so get the current size first
        from_end = whence == smart_open.constants.WHENCE_END and offset < 0
        if from_end:
            assert self._blob is not None  # noqa: S101  # set in __init__, cleared only on close
            raw_reader.size = self._blob.get_blob_properties().get("size", 0)

        if whence == smart_open.constants.WHENCE_START:
            new_position = offset
        elif whence == smart_open.constants.WHENCE_CURRENT:
            new_position = self._position + offset
        else:
            new_position = raw_reader.size + offset
        # never before the start or past the end, like the S3 and HTTP readers
        new_position = smart_open.utils.clamp(new_position, maxval=raw_reader.size)

        # Check if we can satisfy the seek from buffer (forward seek within buffered data)
        # After a failed download, request the current version instead: this one may be gone
        skip = new_position - self._position
        if not from_end and not raw_reader.failed and 0 <= skip <= len(self._current_part):
            self._current_part.read(skip)
            self._position = new_position
            return self._position

        self._position = new_position
        raw_reader.seek(new_position)
        logger.debug("current_pos: %r", self._position)

        self._current_part.empty()
        return self._position

    def tell(self) -> int:
        """Return the current position within the file."""
        self._checkClosed()
        return self._position

    def read(self, size: int | None = -1) -> bytes:
        """Read up to size bytes from the object and return them."""
        self._checkClosed()
        if size is None:
            size = -1
        raw_reader = self._raw_reader
        assert raw_reader is not None  # noqa: S101  # set in __init__, cleared only on close
        if size == 0:
            return b""
        if size < 0:
            # Download first: if this fails, the buffered bytes stay available for a retry.
            remainder = raw_reader.read()
            out = self._read_from_buffer() + remainder
            self._position = raw_reader.size
            return out

        #
        # Return unused data first
        #
        if len(self._current_part) >= size:
            return self._read_from_buffer(size)

        if self._position == raw_reader.size:
            return self._read_from_buffer()

        self._fill_buffer(size)
        return self._read_from_buffer(size)

    def read1(self, size: int | None = -1) -> bytes:
        """This is the same as read()."""
        return self.read(size=size)

    def readline(self, limit: int | None = -1) -> bytes:
        """Read up to and including the next newline, or up to ``limit`` bytes.  Returns the bytes read."""
        self._checkClosed()
        line = self._current_part.readline(limit, self._fill_buffer)
        self._position += len(line)
        return line

    #
    # Internal methods.
    #
    def _read_from_buffer(self, size: int = -1) -> bytes:
        """Remove at most size bytes from our buffer and return them."""
        size = size if size >= 0 else len(self._current_part)
        part = self._current_part.read(size)
        self._position += len(part)
        return part

    def _fill_buffer(self, size: int = -1) -> bool | None:
        raw_reader = self._raw_reader
        assert raw_reader is not None  # noqa: S101  # set in __init__, cleared only on close
        size = max(size, self._current_part._chunk_size)  # noqa: SLF001  # intra-package coupling
        while len(self._current_part) < size and self._position != raw_reader.size:
            # _RawReader has a compatible ``read`` method but is not nominally IO[bytes].
            bytes_read = self._current_part.fill(cast("IO[bytes]", raw_reader))
            if bytes_read == 0:
                logger.debug("reached EOF while filling buffer")
                return True
        return None

    def __str__(self) -> str:
        """Return a short human-readable description of the reader."""
        return f"({self.__class__.__name__}, {self._container_name!r}, {self._blob_name!r})"

    def __repr__(self) -> str:
        """Return an unambiguous representation of the reader."""
        return f"{self.__class__.__name__}(container={self._container_name!r}, blob={self._blob_name!r})"


class Writer(io.BufferedIOBase):
    """Writes bytes to Azure Blob Storage.

    Implements the io.BufferedIOBase interface of the standard library.
    """

    name: str
    _blob: azure.storage.blob.BlobClient | None = None  # so `closed` works if __init__ fails and __del__ runs

    def __init__(
        self,
        container: str,
        blob: str,
        client: _AzureClient,
        blob_kwargs: dict[str, Any] | None = None,
        min_part_size: int = _DEFAULT_MIN_PART_SIZE,
    ) -> None:
        self._container_name = container
        self._blob_name = blob
        self._blob_kwargs = blob_kwargs or {}
        self._min_part_size = min_part_size
        self._total_size = 0
        self._total_parts = 0
        self._bytes_uploaded = 0
        self._current_part = io.BytesIO()
        self._block_list: list[azure.storage.blob.BlobBlock] = []

        self._blob = _get_blob_client(client, container, blob)

    def flush(self) -> None:
        """No-op flush; data is buffered until `close` or `_upload_part`."""
        self._checkClosed()

    def terminate(self) -> None:
        """Do not commit block list on abort.

        Uploaded (uncommitted) blocks will be garbage collected after 7 days.

        See also https://stackoverflow.com/a/69673084/5511061.
        """
        logger.debug("%s: terminating multipart upload", self)
        if not self.closed:
            self._block_list = []
            self._blob = None
        logger.debug("%s: terminated multipart upload", self)

    #
    # Override some methods from io.IOBase.
    #
    def close(self) -> None:
        """Commit the buffered block list and close the stream."""
        logger.debug("close: called")
        if not self.closed:
            blob = self._blob
            assert blob is not None  # noqa: S101  # not closed implies blob is set
            logger.debug("%s: completing multipart upload", self)
            try:
                if self._current_part.tell() > 0:
                    self._upload_part()
                blob.commit_block_list(self._block_list, **self._blob_kwargs)
            finally:
                self._block_list = []
                self._blob = None
            logger.debug("%s: completed multipart upload", self)

    @property
    def closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._blob is None

    def writable(self) -> bool:
        """Return True if the stream supports writing."""
        return True

    def seekable(self) -> bool:
        """Return True; we support `tell` but not `seek` or `truncate`."""
        return True

    def tell(self) -> int:
        """Return the current stream position."""
        self._checkClosed()
        return self._total_size

    #
    # io.BufferedIOBase methods.
    #
    def write(self, b: ReadableBuffer) -> int:
        """Write the given bytes (binary string) to the Azure Blob Storage file.

        There's buffering happening under the covers, so this may not actually
        do any HTTP transfer right away.
        """
        self._checkClosed()
        if not isinstance(b, _BINARY_TYPES):
            msg = f"input must be one of {_BINARY_TYPES!r}, got: {type(b)!r}"
            raise TypeError(msg)

        length = self._current_part.write(b)
        self._total_size += length

        if self._current_part.tell() >= self._min_part_size:
            self._upload_part()

        return length

    def _upload_part(self) -> None:
        blob = self._blob
        assert blob is not None  # noqa: S101  # _upload_part is only called while the writer is open
        part_num = self._total_parts + 1
        content_length = self._current_part.tell()
        range_stop = self._bytes_uploaded + content_length - 1

        # block_id's must be base64 encoded, all the same length, and less than or equal to
        # 64 bytes in size prior to encoding.
        # https://docs.microsoft.com/en-us/python/api/azure-storage-blob/azure.storage.blob.blobclient?view=azure-python#stage-block-block-id--data--length-none----kwargs-
        zero_padded_part_num = str(part_num).zfill(64 // 2)
        block_id = base64.b64encode(zero_padded_part_num.encode())
        self._current_part.seek(0)
        # the SDK accepts bytes block IDs at runtime even though its stubs say str
        try:
            blob.stage_block(block_id, self._current_part.read(content_length))  # ty: ignore[invalid-argument-type]
        except BaseException:
            self.terminate()
            raise
        self._block_list.append(
            azure.storage.blob.BlobBlock(block_id=block_id),  # ty: ignore[invalid-argument-type]
        )

        logger.info(
            "uploading part #%i, %i bytes (total %.3fGiB)",
            part_num,
            content_length,
            range_stop / 1024.0**3,
        )

        self._total_parts += 1
        self._bytes_uploaded += content_length
        self._current_part = io.BytesIO(self._current_part.read())
        self._current_part.seek(0, io.SEEK_END)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close or terminate the writer on context exit."""
        if exc_type is not None:
            self.terminate()
        else:
            self.close()

    def __str__(self) -> str:
        """Return a short human-readable description of the writer."""
        return f"({self.__class__.__name__}, {self._container_name!r}, {self._blob_name!r})"

    def __repr__(self) -> str:
        """Return an unambiguous representation of the writer."""
        return f"{self.__class__.__name__}(container={self._container_name!r}, blob={self._blob_name!r}, min_part_size={self._min_part_size!r})"


class AppendWriter(io.BufferedIOBase):
    """Append bytes to Azure Blob Storage.

    Implements the io.BufferedIOBase interface of the standard library.
    """

    name: str
    _blob: azure.storage.blob.BlobClient | None = None  # so `closed` works if __init__ fails and __del__ runs

    def __init__(
        self,
        container: str,
        blob: str,
        client: _AzureClient,
        blob_kwargs: dict[str, Any] | None = None,
        min_part_size: int = _DEFAULT_MIN_PART_SIZE,
    ) -> None:
        self._container_name = container
        self._blob_name = blob
        self._blob_kwargs = blob_kwargs or {}
        self._min_part_size = min_part_size
        self._total_size = 0
        self._current_part = io.BytesIO()

        self._blob = _get_blob_client(client, container, blob)

    def flush(self) -> None:
        """No-op flush; data is buffered until `close` or `_upload_part`."""
        self._checkClosed()

    def terminate(self) -> None:
        """AppendBlob cannot be aborted, so we do nothing here."""
        if not self.closed:
            self._current_part = io.BytesIO()
            self._blob = None

    def close(self) -> None:
        """No action needed here, as the AppendBlob is automatically committed."""
        if not self.closed:
            try:
                if self._current_part.tell() > 0:
                    self._upload_part()
            finally:
                self._blob = None

    @property
    def closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._blob is None

    def writable(self) -> bool:
        """Return True if the stream supports writing."""
        return True

    def seekable(self) -> bool:
        """Return True; we support `tell` but not `seek` or `truncate`."""
        return True

    def tell(self) -> int:
        """Return the current stream position."""
        self._checkClosed()
        return self._total_size

    def write(self, b: ReadableBuffer) -> int:
        """Append `b` to the AppendBlob, buffering until ``min_part_size``."""
        self._checkClosed()
        if not isinstance(b, _BINARY_TYPES):
            msg = f"input must be one of {_BINARY_TYPES!r}, got: {type(b)!r}"
            raise TypeError(msg)
        length = self._current_part.write(b)
        self._total_size += length
        if self._current_part.tell() >= self._min_part_size:
            self._upload_part()
        return length

    def _upload_part(self) -> None:
        blob = self._blob
        assert blob is not None  # noqa: S101  # _upload_part is only called while the writer is open
        data = self._current_part.getvalue()
        try:
            blob.upload_blob(
                data=data,
                blob_type=azure.storage.blob.BlobType.APPENDBLOB,
                overwrite=False,
                **self._blob_kwargs,
            )
        except BaseException:
            self.terminate()
            raise
        self._current_part = io.BytesIO()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close or terminate the append writer on context exit."""
        if exc_type is not None:
            self.terminate()
        else:
            self.close()

    def __str__(self) -> str:
        """Return a short human-readable description of the append writer."""
        return f"({self.__class__.__name__}, {self._container_name!r}, {self._blob_name!r})"

    def __repr__(self) -> str:
        """Return an unambiguous representation of the append writer."""
        return f"{self.__class__.__name__}(container={self._container_name!r}, blob={self._blob_name!r})"
