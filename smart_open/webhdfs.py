#
# Copyright (C) 2019 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

"""Implements reading and writing to/from WebHDFS.

The main entry point is the :func:`~smart_open.webhdfs.open` function.

"""

from __future__ import annotations

import http.client as httplib
import io
import logging
import posixpath
import re
import urllib.parse
from typing import TYPE_CHECKING, Any, TypedDict

try:
    import requests
except ImportError:
    MISSING_DEPS = True

import smart_open.utils
from smart_open import constants

if TYPE_CHECKING:
    from _typeshed import ReadableBuffer, WriteableBuffer

    from smart_open._typing import TransportParams

logger = logging.getLogger(__name__)

SCHEME = "webhdfs"

URI_EXAMPLES = ("webhdfs://host:port/path/file",)

MIN_PART_SIZE = 50 * 1024**2  # minimum part size for HDFS multipart uploads

_PATH_SEP_RE = re.compile(r"[/\\]")
_READ_RESERVED_PARAMS = frozenset({"op", "offset"})
_WRITE_RESERVED_PARAMS = frozenset({"op", "overwrite"})


def _validate_webhdfs_path(path: str) -> None:
    """Reject parent-directory segments that could escape the ``/webhdfs/v1`` prefix."""
    decoded = urllib.parse.unquote(path)
    for segment in _PATH_SEP_RE.split(decoded):
        if segment.split(";", 1)[0] == "..":
            msg = f"invalid WebHDFS path (parent directory reference not allowed): {path!r}"
            raise ValueError(msg)


def _validate_query_params(query: str, forbidden: frozenset[str]) -> None:
    """Reject query parameters that conflict with parameters controlled by smart_open."""
    for key, _ in urllib.parse.parse_qsl(query, keep_blank_values=True):
        if key.lower() in forbidden:
            msg = f"reserved WebHDFS query parameter {key!r} is not allowed in URI"
            raise ValueError(msg)


class _WebHDFSUri(TypedDict):
    scheme: str
    uri: str


def parse_uri(uri_as_str: str) -> _WebHDFSUri:
    """Return the WebHDFS URI as a dict with `scheme` and `uri` keys."""
    return {"scheme": SCHEME, "uri": uri_as_str}


def open_uri(
    uri: str, mode: str, transport_params: TransportParams
) -> BufferedInputBase | BufferedOutputBase:
    """Open a WebHDFS URI using the given mode and transport params."""
    kwargs = smart_open.utils.check_kwargs(open, transport_params)
    return open(uri, mode, **kwargs)


def open(
    http_uri: str, mode: str, min_part_size: int = MIN_PART_SIZE
) -> BufferedInputBase | BufferedOutputBase:
    """Open a WebHDFS URI for reading or writing.

    Args:
        http_uri: webhdfs url converted to http REST url.
        mode: The mode for opening the object. Must be either "rb" or "wb".
        min_part_size: For writing only.

    Returns:
        A file-like object for reading from or writing to the WebHDFS file.

    Raises:
        NotImplementedError: If the requested mode is not supported.
    """
    if http_uri.startswith(SCHEME):
        http_uri = _convert_to_http_uri(http_uri)

    fobj: BufferedInputBase | BufferedOutputBase
    if mode == constants.READ_BINARY:
        fobj = BufferedInputBase(http_uri)
    elif mode == constants.WRITE_BINARY:
        fobj = BufferedOutputBase(http_uri, min_part_size=min_part_size)
    else:
        msg = f"webhdfs support for mode {mode!r} not implemented"
        raise NotImplementedError(msg)

    fobj.name = posixpath.basename(urllib.parse.urlsplit(http_uri).path)
    return fobj


def _convert_to_http_uri(webhdfs_url: str) -> str:
    """Convert webhdfs uri to http url and return it as text.

    Args:
        webhdfs_url: A URL starting with webhdfs://.

    Returns:
        The converted HTTP URL as a string.
    """
    split_uri = urllib.parse.urlsplit(webhdfs_url)
    _validate_webhdfs_path(split_uri.path)

    forbidden = frozenset({"op", "user.name"}) if split_uri.username else frozenset({"op"})
    _validate_query_params(split_uri.query, forbidden)

    netloc = split_uri.netloc.rpartition("@")[2]
    query = split_uri.query
    if split_uri.username:
        query += (
            ("&" if query else "")
            + "user.name="
            + urllib.parse.quote(urllib.parse.unquote(split_uri.username))
        )

    return urllib.parse.urlunsplit(("http", netloc, "/webhdfs/v1" + split_uri.path, query, ""))


#
# For old unit tests.
#
def convert_to_http_uri(parsed_uri: Any) -> str:
    """Convert a parsed webhdfs URI to its HTTP REST URL (compat wrapper)."""
    return _convert_to_http_uri(parsed_uri.uri)


class BufferedInputBase(io.BufferedIOBase):
    """Buffered WebHDFS reader implementing the `io.BufferedIOBase` interface."""

    name: str
    _reader: io.BufferedReader | None = None  # so `closed` works if __init__ fails and __del__ runs

    def __init__(self, uri: str) -> None:
        split_uri = urllib.parse.urlsplit(uri)
        _validate_webhdfs_path(split_uri.path)
        _validate_query_params(split_uri.query, _READ_RESERVED_PARAMS)
        self._uri = uri

        payload = {"op": "OPEN", "offset": 0}
        self._response = requests.get(self._uri, params=payload, stream=True)  # noqa: S113  # WebHDFS server-side timeouts apply
        if self._response.status_code != httplib.OK:
            raise WebHdfsException.from_response(self._response)
        self._response.raw.auto_close = False  # else urllib3 closes at EOF and BufferedReader raises
        self._reader = io.BufferedReader(self._response.raw)

    #
    # Override some methods from io.IOBase.
    #
    def close(self) -> None:
        """Flush and close this stream."""
        logger.debug("close: called")
        self._reader = None

    @property
    def closed(self) -> bool:
        """Return True if the stream is closed."""
        return self._reader is None

    def readable(self) -> bool:
        """Return True if the stream can be read from."""
        return True

    def seekable(self) -> bool:
        """Return False; the WebHDFS reader does not support seeking."""
        return False

    #
    # io.BufferedIOBase methods.
    #
    def detach(self) -> io.RawIOBase:
        """Unsupported."""
        raise io.UnsupportedOperation

    def read(self, size: int | None = None) -> bytes:
        """Read up to `size` bytes (or all remaining bytes if `size` is None)."""
        return self._open_reader().read(size)

    def read1(self, size: int | None = -1) -> bytes:
        """This is the same as read()."""
        return self.read(size=size)

    def readinto(self, b: WriteableBuffer) -> int:
        """Read up to ``len(b)`` bytes into `b` and return the number of bytes read."""
        return self._open_reader().readinto(b)

    def readline(self, size: int | None = -1) -> bytes:
        """Read and return one line from the WebHDFS stream."""
        return self._open_reader().readline(size)

    def _open_reader(self) -> io.BufferedReader:
        self._checkClosed()
        assert self._reader is not None  # noqa: S101  # not closed implies _reader is set
        return self._reader


class BufferedOutputBase(io.BufferedIOBase):
    """Writes bytes to a WebHDFS file in multipart chunks.

    Args:
        uri: The HTTP WebHDFS REST URL to write to.
        min_part_size: The minimum part size for multipart uploads.
            For writing only.

    Raises:
        WebHdfsException: If the WebHDFS server returns an unexpected status
            code when creating the file.
    """

    name: str

    def __init__(self, uri: str, min_part_size: int = MIN_PART_SIZE) -> None:
        split_uri = urllib.parse.urlsplit(uri)
        _validate_webhdfs_path(split_uri.path)
        _validate_query_params(split_uri.query, _WRITE_RESERVED_PARAMS)
        self._uri = uri
        self.min_part_size = min_part_size
        # creating empty file first
        payload = {"op": "CREATE", "overwrite": True}
        init_response = requests.put(self._uri, params=payload, allow_redirects=False)  # noqa: S113  # WebHDFS server-side timeouts apply
        if not init_response.status_code == httplib.TEMPORARY_REDIRECT:
            raise WebHdfsException.from_response(init_response)
        uri = init_response.headers["location"]
        response = requests.put(uri, data="", headers={"content-type": "application/octet-stream"})  # noqa: S113  # WebHDFS server-side timeouts apply
        if not response.status_code == httplib.CREATED:
            raise WebHdfsException.from_response(response)
        self.lines: list[bytes] = []
        self.parts = 0
        self.chunk_bytes = 0
        self.total_size = 0

    #
    # Override some methods from io.IOBase.
    #
    def writable(self) -> bool:
        """Return True if the stream supports writing."""
        return True

    #
    # io.BufferedIOBase methods.
    #
    def detach(self) -> io.RawIOBase:
        """Unsupported."""
        msg = "detach() not supported"
        raise io.UnsupportedOperation(msg)

    def _upload(self, data: bytes) -> None:
        payload = {"op": "APPEND"}
        init_response = requests.post(self._uri, params=payload, allow_redirects=False)  # noqa: S113  # WebHDFS server-side timeouts apply
        if not init_response.status_code == httplib.TEMPORARY_REDIRECT:
            raise WebHdfsException.from_response(init_response)
        uri = init_response.headers["location"]
        response = requests.post(uri, data=data, headers={"content-type": "application/octet-stream"})  # noqa: S113  # WebHDFS server-side timeouts apply
        if not response.status_code == httplib.OK:
            raise WebHdfsException.from_response(response)

    def write(self, b: ReadableBuffer) -> int:
        """Write the given buffer into the WebHDFS file from constructor."""
        self._checkClosed()

        if not isinstance(b, bytes):
            b = memoryview(b).tobytes()

        self.lines.append(b)
        self.chunk_bytes += len(b)
        self.total_size += len(b)

        if self.chunk_bytes >= self.min_part_size:
            buff = b"".join(self.lines)
            logger.info(
                "uploading part #%i, %i bytes (total %.3fGiB)",
                self.parts,
                len(buff),
                self.total_size / 1024.0**3,
            )
            self._upload(buff)
            logger.debug("upload of part #%i finished", self.parts)
            self.parts += 1
            self.lines, self.chunk_bytes = [], 0

        return len(b)

    def close(self) -> None:
        """Flush any remaining buffered bytes to WebHDFS and close the stream."""
        if self.closed:
            return
        buff = b"".join(self.lines)
        if buff:
            logger.info(
                "uploading last part #%i, %i bytes (total %.3fGiB)",
                self.parts,
                len(buff),
                self.total_size / 1024.0**3,
            )
            self._upload(buff)
            logger.debug("upload of last part #%i finished", self.parts)
        super().close()


class WebHdfsException(Exception):  # noqa: N818  # public name
    """Exception raised when WebHDFS returns an unexpected HTTP status code."""

    def __init__(self, msg: str = "", status_code: int | None = None) -> None:
        self.msg = msg
        self.status_code = status_code
        super().__init__(repr(self))

    def __repr__(self) -> str:
        """Return an unambiguous representation of the exception."""
        return f"{self.__class__.__name__}(status_code={self.status_code}, msg={self.msg!r})"

    @classmethod
    def from_response(cls, response: requests.Response) -> WebHdfsException:
        """Build a `WebHdfsException` from a failed `requests.Response`."""
        return cls(msg=response.text, status_code=response.status_code)
