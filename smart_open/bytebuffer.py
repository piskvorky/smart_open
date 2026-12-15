#
# Copyright (C) 2019 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
"""Implements ByteBuffer class for amortizing network transfer overhead."""

from __future__ import annotations

import io
from typing import IO, TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable


class ByteBuffer:
    """Byte buffer that allows callers to read data with minimal copying, and has a fast ``__len__`` method.

    The buffer is parametrized by its ``chunk_size``, which is the number of
    bytes that it will read in from the supplied reader or iterable when the
    buffer is being filled. As the primary use case for this buffer is to
    amortize the overhead costs of transferring data over the network (rather
    than capping memory consumption), it leads to more predictable performance
    to always read the same amount of bytes each time the buffer is filled,
    hence the ``chunk_size`` parameter instead of some fixed capacity.

    The bytes are stored in a bytestring, and previously-read bytes are freed
    when the buffer is next filled (by slicing the bytestring into a smaller
    copy).

    Args:
        chunk_size: The number of bytes that will be read from the supplied reader
            or iterable when filling the buffer.

    Example:
        >>> buf = ByteBuffer(chunk_size=8)
        >>> message_bytes = iter([b"Hello, W", b"orld!"])
        >>> buf.fill(message_bytes)
        8
        >>> len(buf)  # only chunk_size bytes are filled
        8
        >>> buf.peek()
        b'Hello, W'
        >>> len(buf)  # peek() does not change read position
        8
        >>> buf.read(6)
        b'Hello,'
        >>> len(buf)  # read() does change read position
        2
        >>> buf.fill(message_bytes)
        5
        >>> buf.read()
        b' World!'
        >>> len(buf)
        0
    """

    def __init__(self, chunk_size: int = io.DEFAULT_BUFFER_SIZE) -> None:
        self._chunk_size = chunk_size
        self.empty()

    def __len__(self) -> int:
        """Return the number of unread bytes in the buffer as an int."""
        return len(self._bytes) - self._pos

    def read(self, size: int = -1) -> bytes:
        """Read bytes from the buffer and advance the read position.

        Args:
            size: Maximum number of bytes to read. If negative or not supplied, read
                all unread bytes in the buffer.

        Returns:
            The bytes read from the buffer.
        """
        pos = self._pos
        if size < 0 or size > len(self._bytes) - pos:
            part = bytes(self._bytes[pos:] if pos else self._bytes)  # nothing read yet: one copy, no slice
        else:
            part = bytes(self._bytes[pos : pos + size])
        self._pos = pos + len(part)
        return part

    def peek(self, size: int = -1) -> bytes:
        """Get bytes from the buffer without advancing the read position.

        Args:
            size: Maximum number of bytes to return. If negative or not supplied,
                return all unread bytes in the buffer.

        Returns:
            The peeked bytes from the buffer.
        """
        pos = self._pos
        if size < 0 or size > len(self._bytes) - pos:
            return bytes(self._bytes[pos:] if pos else self._bytes)  # nothing read yet: one copy, no slice

        return bytes(self._bytes[pos : pos + size])

    def empty(self) -> None:
        """Remove all bytes from the buffer."""
        self._bytes = bytearray()
        self._pos = 0

    def fill(self, source: IO[bytes] | Iterable[bytes], size: int = -1) -> int:
        """Fill the buffer with bytes from source.

        Reads from ``source`` until one of these conditions is met:

        * ``size`` bytes have been read from source (if ``size >= 0``);
        * ``chunk_size`` bytes have been read from source;
        * no more bytes can be read from source.

        Note:
            All previously-read bytes in the buffer are removed.

        Args:
            source: The source of bytes to fill the buffer with, either a file-like
                object or an iterable/list of bytes. If this argument has the ``read``
                attribute, it's assumed to be a file-like object and ``read`` is called
                to get the bytes; otherwise it's assumed to be an iterable or list that
                contains bytes, and a for loop is used to get the bytes.
            size: The number of bytes to try to read from source. If not supplied,
                negative, or larger than the buffer's ``chunk_size``, then ``chunk_size``
                bytes are read. Note that if source is an iterable or list, then
                it's possible that more than size bytes will be read if iterating
                over source produces more than one byte at a time.

        Returns:
            The number of new bytes added to the buffer.
        """
        size = size if size >= 0 else self._chunk_size
        size = min(size, self._chunk_size)

        if self._pos != 0:
            self._bytes = self._bytes[self._pos :]
            self._pos = 0

        if size == 0:
            return 0

        if hasattr(source, "read"):
            new_bytes = cast("IO[bytes]", source).read(size)
        else:
            new_bytes = bytearray()
            for more_bytes in source:
                new_bytes += more_bytes
                if len(new_bytes) >= size:
                    break

        self._bytes += new_bytes
        return len(new_bytes)

    def readline(
        self,
        terminator: bytes,
        limit: int | None = -1,
        fill: Callable[[], object] | None = None,
    ) -> bytes:
        """Read a line from this buffer efficiently.

        A line is a contiguous sequence of bytes that ends with either:

        1. The ``terminator`` bytes
        2. ``limit`` bytes, if ``limit`` is not negative
        3. The end of the buffer itself, or with ``fill``, the end of the source

        Args:
            terminator: The line terminator bytes.
            limit: Maximum number of bytes to return. If negative or None, no limit.
            fill: Called when the buffer runs out mid line, to add more bytes.
                A buffer still empty afterwards means the end of the source.

        Returns:
            The line bytes (including the terminator if present).
        """
        if limit is None:
            limit = -1
        index = self._bytes.find(terminator, self._pos)
        if index != -1:  # fast path: the line ends in this buffer
            end = index + len(terminator)
            if 0 <= limit < end - self._pos:
                end = self._pos + limit
            line = bytes(self._bytes[self._pos : end])
            self._pos = end
            return line
        parts: list[bytes] = []
        tail = b""  # bytes already read that may start a terminator ending in this buffer
        while True:
            index = (tail + self.peek(len(terminator) - 1)).find(terminator) if tail else -1
            if index != -1:
                size = index + len(terminator) - len(tail)
            else:
                index = self._bytes.find(terminator, self._pos)
                size = len(self) if index == -1 else index - self._pos + len(terminator)
            if limit >= 0:
                size = min(size, limit)
                limit -= size
            parts.append(self.read(size))
            if index != -1 or limit == 0 or fill is None:
                break
            if len(terminator) > 1:
                tail = (tail + parts[-1][1 - len(terminator) :])[1 - len(terminator) :]
            fill()
            if not len(self):
                break
        return b"".join(parts)
