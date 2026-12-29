#
# Copyright (C) 2019 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
import functools
import io
import random
import tracemalloc
import unittest

import pytest

import smart_open.bytebuffer

CHUNK_SIZE = 1024


def int2byte(i):
    """Int2byte."""
    return bytes((i,))


def random_byte_string(length=CHUNK_SIZE):
    """Random byte string."""
    rand_bytes = [int2byte(random.randint(0, 255)) for _ in range(length)]  # noqa: S311  # random in test is fine
    return b"".join(rand_bytes)


def bytebuffer_and_random_contents():
    """Bytebuffer and random contents."""
    buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
    contents = random_byte_string(CHUNK_SIZE)
    content_reader = io.BytesIO(contents)
    buf.fill(content_reader)

    return [buf, contents]


class ByteBufferTest(unittest.TestCase):
    """Tests for Byte Buffer."""

    def test_len(self):
        """Len."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        assert len(buf) == 0

        contents = b"foo bar baz"
        buf._bytes = contents  # test reaches into private state
        assert len(buf) == len(contents)

        pos = 4
        buf._pos = pos  # test reaches into private state
        assert len(buf) == len(contents) - pos

    def test_fill_from_reader(self):
        """Fill from reader."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        contents = random_byte_string(CHUNK_SIZE)
        content_reader = io.BytesIO(contents)

        bytes_filled = buf.fill(content_reader)
        assert bytes_filled == CHUNK_SIZE
        assert len(buf) == CHUNK_SIZE
        assert buf._bytes == contents  # test reaches into private state

    def test_fill_from_iterable(self):
        """Fill from iterable."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        contents = random_byte_string(CHUNK_SIZE)
        contents_iter = (contents[i : i + 8] for i in range(0, CHUNK_SIZE, 8))

        bytes_filled = buf.fill(contents_iter)
        assert bytes_filled == CHUNK_SIZE
        assert len(buf) == CHUNK_SIZE
        assert buf._bytes == contents  # test reaches into private state

    def test_fill_from_list(self):
        """Fill from list."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        contents = random_byte_string(CHUNK_SIZE)
        contents_list = [contents[i : i + 7] for i in range(0, CHUNK_SIZE, 7)]

        bytes_filled = buf.fill(contents_list)
        assert bytes_filled == CHUNK_SIZE
        assert len(buf) == CHUNK_SIZE
        assert buf._bytes == contents  # test reaches into private state

    def test_fill_multiple(self):
        """Fill multiple."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        long_contents = random_byte_string(CHUNK_SIZE * 4)
        long_content_reader = io.BytesIO(long_contents)

        first_bytes_filled = buf.fill(long_content_reader)
        assert first_bytes_filled == CHUNK_SIZE

        second_bytes_filled = buf.fill(long_content_reader)
        assert second_bytes_filled == CHUNK_SIZE
        assert len(buf) == 2 * CHUNK_SIZE

    def test_fill_size(self):
        """Fill size."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        contents = random_byte_string(CHUNK_SIZE * 2)
        content_reader = io.BytesIO(contents)
        fill_size = int(CHUNK_SIZE / 2)

        bytes_filled = buf.fill(content_reader, size=fill_size)

        assert bytes_filled == fill_size
        assert len(buf) == fill_size

        second_bytes_filled = buf.fill(content_reader, size=CHUNK_SIZE + 1)
        assert second_bytes_filled == CHUNK_SIZE
        assert len(buf) == fill_size + CHUNK_SIZE

    def test_fill_zero_size_from_iterable(self):
        """A zero-size fill must not advance an iterable source."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        buf.fill(io.BytesIO(b"existing"))
        buf.read(3)
        source = iter([b"first", b"second"])

        assert buf.fill(source, size=0) == 0
        assert buf.peek() == b"sting"
        assert next(source) == b"first"

    def test_fill_zero_size_from_reader(self):
        """A zero-size fill preserves unread bytes and the reader position."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        buf.fill(io.BytesIO(b"existing"))
        buf.read(3)
        source = io.BytesIO(b"new data")

        assert buf.fill(source, size=0) == 0
        assert buf.peek() == b"sting"
        assert source.tell() == 0

    def test_fill_reader_exhaustion(self):
        """Fill reader exhaustion."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        short_content_size = int(CHUNK_SIZE / 4)
        short_contents = random_byte_string(short_content_size)
        short_content_reader = io.BytesIO(short_contents)

        bytes_filled = buf.fill(short_content_reader)
        assert bytes_filled == short_content_size
        assert len(buf) == short_content_size

    def test_fill_iterable_exhaustion(self):
        """Fill iterable exhaustion."""
        buf = smart_open.bytebuffer.ByteBuffer(CHUNK_SIZE)
        short_content_size = int(CHUNK_SIZE / 4)
        short_contents = random_byte_string(short_content_size)
        short_contents_iter = (short_contents[i : i + 8] for i in range(0, short_content_size, 8))

        bytes_filled = buf.fill(short_contents_iter)
        assert bytes_filled == short_content_size
        assert len(buf) == short_content_size

    def test_empty(self):
        """Empty."""
        buf, _ = bytebuffer_and_random_contents()

        assert len(buf) == CHUNK_SIZE
        buf.empty()
        assert len(buf) == 0

    def test_peek(self):
        """Peek."""
        buf, contents = bytebuffer_and_random_contents()

        assert buf.peek() == contents
        assert len(buf) == CHUNK_SIZE
        assert buf.peek(64) == contents[0:64]
        assert buf.peek(CHUNK_SIZE * 10) == contents

    def test_read(self):
        """Read."""
        buf, contents = bytebuffer_and_random_contents()

        assert buf.read() == contents
        assert len(buf) == 0
        assert buf.read() == b""

    def test_read_size(self):
        """Read size."""
        buf, contents = bytebuffer_and_random_contents()
        read_size = 128

        assert buf.read(read_size) == contents[:read_size]
        assert len(buf) == CHUNK_SIZE - read_size

        assert buf.read(CHUNK_SIZE * 2) == contents[read_size:]
        assert len(buf) == 0

    def test_readline(self):
        """Does the readline function work as expected in the simple case?"""
        expected = (b"this is the very first line\n", b"and this the second")
        buf = smart_open.bytebuffer.ByteBuffer()
        buf.fill(io.BytesIO(b"".join(expected)))

        first_line = buf.readline()
        assert expected[0] == first_line

        second_line = buf.readline()
        assert expected[1] == second_line

    def test_readline_middle(self):
        """Does the readline function work when we're in the middle of the buffer?"""
        expected = (b"this is the very first line\n", b"and this the second")
        buf = smart_open.bytebuffer.ByteBuffer()
        buf.fill(io.BytesIO(b"".join(expected)))

        buf.read(5)
        first_line = buf.readline()
        assert expected[0][5:] == first_line

        buf.read(5)
        second_line = buf.readline()
        assert expected[1][5:] == second_line


@pytest.mark.parametrize("chunk_size", [1, 2, 64])
def test_readline_across_refills(chunk_size):
    """Does readline find a newline that comes with a later refill, and the end of the source?"""
    lines = [b"first\n", b"\n", b"second\n", b"tail", b""]
    source = io.BytesIO(b"".join(lines))
    buf = smart_open.bytebuffer.ByteBuffer(chunk_size)
    assert [buf.readline(fill=functools.partial(buf.fill, source)) for _ in lines] == lines


def test_readline_search_limit():
    """Search only the bytes readline can return, including after a refill."""
    searches = []

    class TrackedBytes(bytearray):
        def find(self, sub, start=0, end=None):
            searches.append(self[start:end])
            return super().find(sub, start, end)

    source = io.BytesIO(b"abcdefghi\n")
    buf = smart_open.bytebuffer.ByteBuffer(5)

    def fill():
        buf.fill(source)
        buf._bytes = TrackedBytes(buf._bytes)

    fill()
    assert buf.read(1) == b"a"
    assert buf.readline(2, fill) == b"bc"
    assert buf.readline(4, fill) == b"defg"
    assert searches == [b"bc", b"de", b"fg"]
    assert buf.peek() == b"hi\n"


@pytest.mark.parametrize("method", ["read", "peek"])
@pytest.mark.parametrize("extra", [None, 0, 1])
def test_whole_buffer_is_copied_once(method, extra):
    """Taking the whole buffer allocates one copy, also when size is exactly the buffer length."""
    contents = bytes(1024 * 1024)
    buf = smart_open.bytebuffer.ByteBuffer(len(contents))
    buf.fill(io.BytesIO(contents))
    size = -1 if extra is None else len(contents) + extra

    tracemalloc.start()
    try:
        part = getattr(buf, method)(size)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()

    assert part == contents
    assert peak < 1.5 * len(contents)
