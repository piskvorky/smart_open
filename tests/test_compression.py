#
# Copyright (C) 2020 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
import bz2
import gzip
import io
import lzma
import sys
import warnings
from unittest import mock

import pytest

if sys.version_info >= (3, 14):
    from compression import zstd
else:
    from backports import zstd
import lz4.frame

import smart_open.compression

plain = "доброе утро планета!".encode()


def label(thing, name):
    """Label."""
    thing.name = name
    return thing


@pytest.mark.parametrize(
    ("fileobj", "compression", "filename"),
    [
        (io.BytesIO(plain), "disable", None),
        (io.BytesIO(plain), "disable", ""),
        (io.BytesIO(plain), "infer_from_extension", "file.txt"),
        (io.BytesIO(plain), "infer_from_extension", "file.TXT"),
        (io.BytesIO(plain), ".unknown", ""),
        (io.BytesIO(gzip.compress(plain)), "infer_from_extension", "file.gz"),
        (io.BytesIO(gzip.compress(plain)), "infer_from_extension", "file.GZ"),
        (label(io.BytesIO(gzip.compress(plain)), "file.gz"), "infer_from_extension", ""),
        (io.BytesIO(gzip.compress(plain)), ".gz", "file.gz"),
        (io.BytesIO(gzip.compress(plain)), ".GZ", "file.bin"),
        (io.BytesIO(zstd.compress(plain)), "infer_from_extension", "file.zst"),
        (io.BytesIO(zstd.compress(plain)), "infer_from_extension", "file.ZST"),
        (label(io.BytesIO(zstd.compress(plain)), "file.zst"), "infer_from_extension", ""),
        (io.BytesIO(zstd.compress(plain)), ".zst", "file.zst"),
        (io.BytesIO(zstd.compress(plain)), ".ZST", "file.bin"),
        (io.BytesIO(lzma.compress(plain)), "infer_from_extension", "file.xz"),
        (io.BytesIO(lzma.compress(plain)), "infer_from_extension", "file.XZ"),
        (label(io.BytesIO(lzma.compress(plain)), "file.xz"), "infer_from_extension", ""),
        (io.BytesIO(lzma.compress(plain)), ".xz", "file.xz"),
        (io.BytesIO(lzma.compress(plain)), ".XZ", "file.bin"),
        (io.BytesIO(bz2.compress(plain)), "infer_from_extension", "file.bz2"),
        (io.BytesIO(bz2.compress(plain)), "infer_from_extension", "file.BZ2"),
        (label(io.BytesIO(bz2.compress(plain)), "file.bz2"), "infer_from_extension", ""),
        (io.BytesIO(bz2.compress(plain)), ".bz2", "file.bz2"),
        (io.BytesIO(bz2.compress(plain)), ".BZ2", "file.bin"),
        (io.BytesIO(lz4.frame.compress(plain)), "infer_from_extension", "file.lz4"),
        (io.BytesIO(lz4.frame.compress(plain)), "infer_from_extension", "file.LZ4"),
        (label(io.BytesIO(lz4.frame.compress(plain)), "file.lz4"), "infer_from_extension", ""),
        (io.BytesIO(lz4.frame.compress(plain)), ".lz4", "file.lz4"),
        (io.BytesIO(lz4.frame.compress(plain)), ".LZ4", "file.bin"),
    ],
)
def test_compression_wrapper_read(fileobj, compression, filename):
    """Compression wrapper read."""
    wrapped = smart_open.compression.compression_wrapper(fileobj, "rb", compression, filename)
    assert wrapped.read() == plain


@pytest.mark.parametrize(
    "compression",
    [".gz", ".GZ", ".Gz"],
)
def test_open_explicit_compression_case_insensitive(compression, tmp_path):
    """Explicit compression extensions are accepted regardless of letter case."""
    payload = b"hello world"
    path = tmp_path / "file.bin"
    with smart_open.open(path, "wb", compression=compression) as fout:
        fout.write(payload)
    with smart_open.open(path, "rb", compression=compression) as fin:
        assert fin.read() == payload
    assert path.read_bytes() != payload


@pytest.mark.parametrize("extension", [".bz2", ".gz", ".lz4", ".xz", ".zst"])
@pytest.mark.parametrize("encoding", ["utf-16", "utf-32", "utf-16-le", "utf-8-sig"])
def test_text_encodings(tmp_path, extension, encoding):
    """Compressed text should have the same bytes as str.encode() gives, so with one byte order mark at most."""
    path = tmp_path / f"text{extension}"

    with smart_open.open(path, "w", encoding=encoding, newline="") as fout:
        fout.write("hello\n")
        fout.write("world\n")

    with smart_open.open(path, "rb") as fin:
        assert fin.read() == "hello\nworld\n".encode(encoding)
    with smart_open.open(path, encoding=encoding) as fin:
        assert fin.read() == "hello\nworld\n"


@pytest.mark.parametrize("extension", [".bz2", ".gz", ".lz4", ".xz", ".zst"])
def test_write_nothing(tmp_path, extension):
    """A compressed file closed without writing to it should be readable, and empty."""
    path = tmp_path / f"empty{extension}"

    with smart_open.open(path, "wb"):
        pass

    with smart_open.open(path, "rb") as fin:
        assert fin.read() == b""


@pytest.mark.parametrize("extension", [".bz2", ".gz", ".lz4", ".xz", ".zst"])
def test_compression_wrapper_text_mode(extension):
    """The wrapper also takes a text mode, which smart_open.open never passes to it."""
    fileobj = io.BytesIO()
    with smart_open.compression.compression_wrapper(fileobj, "wt", extension) as fout:
        fout.write("hello")
    fileobj.seek(0)
    with smart_open.compression.compression_wrapper(fileobj, "rt", extension) as fin:
        assert fin.read() == "hello"


@pytest.mark.parametrize("extension", [".bz2", ".gz", ".lz4", ".xz", ".zst"])
def test_text_write_keeps_data_when_block_raises(extension, tmp_path):
    """Finish the compressed stream on error, as binary mode does."""
    path = tmp_path / f"file{extension}"
    with (  # noqa: PT012  # the error has to leave the stream's with block
        pytest.raises(KeyError),
        smart_open.open(path, "w", encoding="utf-8") as fout,
    ):
        fout.write("hello")
        raise KeyError
    with smart_open.open(path, encoding="utf-8") as fin:
        assert fin.read() == "hello"


def test_text_append_keeps_old_data_when_block_raises(tmp_path):
    """An error while appending must not make the existing data unreadable."""
    path = tmp_path / "file.gz"
    path.write_bytes(gzip.compress(b"old "))
    with (  # noqa: PT012  # the error has to leave the stream's with block
        pytest.raises(KeyError),
        smart_open.open(path, "a", encoding="utf-8") as fout,
    ):
        fout.write("new")
        raise KeyError
    with smart_open.open(path, encoding="utf-8") as fin:
        assert fin.read() == "old new"


def test_rejected_update_does_not_truncate_local_file(tmp_path):
    """Inferring compression must not truncate the file on an invalid update."""
    path = tmp_path / "file.GZ"
    original = gzip.compress(plain)
    path.write_bytes(original)
    with pytest.raises(ValueError, match="unsupported for mode"):
        smart_open.open(path, "w+b")
    assert path.read_bytes() == original


def test_rejected_update_does_not_create_local_file(tmp_path):
    """Explicit compression must not create the file on an invalid update."""
    path = tmp_path / "file.bin"
    with pytest.raises(ValueError, match="unsupported for mode"):
        smart_open.open(path, "a+", compression=".gz")
    assert not path.exists()


def test_open_registered_uppercase_extension(tmp_path, monkeypatch):
    """The extension passed to register_compressor also works as explicit compression."""
    monkeypatch.setattr(smart_open.compression, "_COMPRESSOR_REGISTRY", {})
    smart_open.register_compressor(".FOO", gzip.open)
    path = tmp_path / "file.bin"
    path.write_bytes(gzip.compress(plain))
    with smart_open.open(path, "rb", compression=".FOO") as fin:
        assert fin.read() == plain


@pytest.mark.parametrize(
    ("content_encoding", "compression", "filename", "expected"),
    [
        ("gzip", "infer_from_extension", "file.csv", 1),
        ("gzip", "infer_from_extension", "file.csv.gz", 0),
        ("gzip", ".gz", "file.csv", 0),
        ("gzip", "disable", "file.csv", 0),
        ("identity", "infer_from_extension", "file.csv", 0),
        ("", "infer_from_extension", "file.csv", 0),
        (None, "infer_from_extension", "file.csv", 0),
        (mock.Mock(), "infer_from_extension", "file.csv", 0),
    ],
)
def test_warns_when_an_encoded_file_is_not_decompressed(content_encoding, compression, filename, expected):
    """Warn only when nobody decided about the compression of a file that says it is compressed."""
    fileobj = io.BytesIO(gzip.compress(plain))
    fileobj.content_encoding = content_encoding
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        smart_open.compression.compression_wrapper(fileobj, "rb", compression, filename=filename)
    assert len(caught) == expected
