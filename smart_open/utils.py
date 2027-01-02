#
# Copyright (C) 2020 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

"""Helper functions for documentation, etc."""

from __future__ import annotations

import contextlib
import inspect
import io
import logging
import urllib.parse
from typing import IO, TYPE_CHECKING, Any, cast

import wrapt

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from types import TracebackType

logger = logging.getLogger(__name__)

QUESTION_MARK_PLACEHOLDER = "///smart_open.utils.QUESTION_MARK_PLACEHOLDER///"


def inspect_kwargs(kallable: Callable[..., Any]) -> dict[str, Any]:
    """Return a ``{name: default}`` mapping for every default-valued kwarg of `kallable`."""
    signature = inspect.signature(kallable)
    return {
        name: param.default
        for name, param in signature.parameters.items()
        if param.default != inspect.Parameter.empty
    }


def check_kwargs(kallable: Callable[..., Any], kwargs: dict[str, Any]) -> dict[str, Any]:
    """Check which keyword arguments the callable supports.

    Args:
        kallable: A function or method to test.
        kwargs: The keyword arguments to check.  If the callable doesn't support any
            of these, a warning message will get printed.

    Returns:
        A dictionary of argument names and values supported by the callable.
    """
    supported_keywords = sorted(inspect_kwargs(kallable))
    unsupported_keywords = [k for k in sorted(kwargs) if k not in supported_keywords]
    supported_kwargs = {k: v for (k, v) in kwargs.items() if k in supported_keywords}

    if unsupported_keywords:
        logger.warning("ignoring unsupported keyword arguments: %r", unsupported_keywords)

    return supported_kwargs


def clamp(value: int, minval: int = 0, maxval: int | None = None) -> int:
    """Clamp a numeric value to a specific range.

    Args:
        value: The value to clamp.
        minval: The lower bound.
        maxval: The upper bound.

    Returns:
        The clamped value.  It will be in the range ``[minval, maxval]``.
    """
    if maxval is not None:
        value = min(value, maxval)
    return max(value, minval)


def make_range_string(start: int | None = None, stop: int | None = None) -> str:
    """Create a byte range specifier in accordance with RFC-2616.

    Args:
        start: The start of the byte range.  If unspecified, stop indicated offset from EOF.
        stop: The end of the byte range.  If unspecified, indicates EOF.

    Returns:
        A byte range specifier.

    Raises:
        ValueError: If neither ``start`` nor ``stop`` are specified.
    """
    #
    # https://www.w3.org/Protocols/rfc2616/rfc2616-sec14.html#sec14.35
    #
    if start is None and stop is None:
        msg = "make_range_string requires either a stop or start value"
        raise ValueError(msg)
    start_str = "" if start is None else str(start)
    stop_str = "" if stop is None else str(stop)
    return f"bytes={start_str}-{stop_str}"


def parse_content_range(content_range: str) -> tuple[str, int, int, int]:
    """Extract units, start, stop, and length from a content range header like "bytes 0-846981/846982".

    Assumes a properly formatted content-range header from S3.
    See werkzeug.http.parse_content_range_header for a more robust version.

    Args:
        content_range: The content-range header to parse.

    Returns:
        A tuple ``(units, start, stop, length)`` of one string and three integers
        from the content-range header.
    """
    units, numbers = content_range.split(" ", 1)
    range, length = numbers.split("/", 1)
    start, stop = range.split("-", 1)
    return units, int(start), int(stop), int(length)


def safe_urlsplit(url: str) -> urllib.parse.SplitResult:
    """This is a hack to prevent the regular urlsplit from splitting around question marks.

    A question mark (?) in a URL typically indicates the start of a
    querystring, and the standard library's urlparse function handles the
    querystring separately.  Unfortunately, question marks can also appear
    _inside_ the actual URL for some schemas like S3, GS.
    Use this for every scheme without a querystring, so not for HTTP and WebHDFS.

    Replaces question marks with a special placeholder substring prior to
    splitting.  This work-around behavior is disabled in the unlikely event the
    placeholder is already part of the URL.  If this affects you, consider
    changing the value of QUESTION_MARK_PLACEHOLDER to something more suitable.

    See Also:
        - https://bugs.python.org/issue43882
        - https://github.com/python/cpython/blob/3.14/Lib/urllib/parse.py
        - https://github.com/piskvorky/smart_open/issues/285
        - https://github.com/piskvorky/smart_open/issues/458
        - ``smart_open/utils.py:QUESTION_MARK_PLACEHOLDER``
    """
    sr = urllib.parse.urlsplit(url, allow_fragments=False)

    placeholder = None
    if "?" in url and QUESTION_MARK_PLACEHOLDER not in url:
        #
        # This is safe because people will _almost never_ use the below
        # substring in a URL.  If they do, then they're asking for trouble,
        # and this special handling will simply not happen for them.
        #
        placeholder = QUESTION_MARK_PLACEHOLDER
        url = url.replace("?", placeholder)
        sr = urllib.parse.urlsplit(url, allow_fragments=False)

    if placeholder is None:
        return sr

    path = sr.path.replace(placeholder, "?")
    return urllib.parse.SplitResult(sr.scheme, sr.netloc, path, "", "")


def url_for_message(url: str) -> str:
    """Return the URL without its userinfo and query, which can carry passwords, tokens and signatures."""
    split_url = urllib.parse.urlsplit(url)
    netloc = split_url.netloc.rpartition("@")[2]
    return urllib.parse.urlunsplit((split_url.scheme, netloc, split_url.path, "", ""))


@contextlib.contextmanager
def hide_url_credentials() -> Iterator[None]:
    """Remove the query from the URL in the message of a connection error of requests, also in its traceback.

    The message is that of the urllib3 error which requests wraps and chains, so this changes that error.
    """
    import requests
    import urllib3

    try:
        yield
    except requests.RequestException as err:
        cause = err.args[0] if err.args else None
        if isinstance(cause, urllib3.exceptions.MaxRetryError) and cause.url:
            url = url_for_message(cause.url)
            cause.args = (str(cause).replace(cause.url, url),)
            cause.url = url  # unpickling makes the message from it again
        raise


class TextIOWrapper(io.TextIOWrapper):
    """`io.TextIOWrapper` subclass that passes exceptions on to the buffer instead of closing it."""

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close when there was no exception, otherwise exit the underlying buffer with it.

        Without this patch, TextIOWrapper would call self.buffer.close() during
        exception handling, which is unwanted for e.g. s3 and azure. They only call
        self.close() when there was no exception (self.terminate() otherwise) to avoid
        committing unfinished/failed uploads. Compressors do close on exceptions, to
        finish the compressed stream.
        """
        if exc_type is None:
            self.close()
        else:
            cast("IO[bytes]", self.buffer).__exit__(exc_type, exc_val, exc_tb)


class FileLikeProxy(wrapt.ObjectProxy):
    """Wrap an `outer` file-like object so that closing it also closes `inner`."""

    __inner: Any = ...  # initialized before wrapt disallows __setattr__ on certain objects

    def __init__(self, outer: IO[Any], inner: IO[Any]) -> None:
        super().__init__(outer)
        self.__inner = inner

    def __enter__(self) -> Any:
        """This explicit proxy method is only required for pylance ref #916."""
        return self.__wrapped__.__enter__()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> Any:
        """Exit inner with any exception raised while exiting outer."""
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        except BaseException as error:
            if exc_value is not None and isinstance(error, ValueError):
                return None  # a compressor cannot finish on a transport that closed after a failed upload, so keep the upload error
            exc_type, exc_value, traceback = type(error), error, error.__traceback__
            raise
        finally:
            self.__inner.__exit__(exc_type, exc_value, traceback)

    def __next__(self) -> Any:
        """Delegate iteration to the wrapped file-like object."""
        return self.__wrapped__.__next__()

    def close(self) -> None:
        """Close both the wrapped object and the inner object."""
        try:
            return self.__wrapped__.close()
        finally:
            if self.__inner != self.__wrapped__:  # Don't close again if inner and wrapped are the same
                self.__inner.close()
