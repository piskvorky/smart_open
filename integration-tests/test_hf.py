#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

import os
import unittest

import huggingface_hub

import smart_open

# Any public dataset works: the hub serves anonymous reads.
BASE_URL = "hf://datasets/wikimedia/wikipedia"

# A repository you can write to, e.g. hf://datasets/username/smart_open_test
# Writes need a token with write access, taken from the HF_TOKEN environment variable.
SO_HF_URL = os.environ.get("SO_HF_URL")


class ReadTest(unittest.TestCase):
    """Read from a public dataset, without credentials."""

    def test_read_text(self):
        """Read a text file from the hub."""
        with smart_open.open(BASE_URL + "/README.md", encoding="utf-8") as fin:
            assert fin.read().startswith("---\n")

    def test_read_binary(self):
        """Read a text file from the hub in binary mode."""
        with smart_open.open(BASE_URL + "/README.md", "rb") as fin:
            assert fin.read().startswith(b"---\n")

    def test_seek(self):
        """The hub stream supports seeking, unlike some other transports."""
        with smart_open.open(BASE_URL + "/README.md", "rb") as fin:
            assert fin.read(4) == b"---\n"
            fin.seek(0)
            assert fin.read(4) == b"---\n"


@unittest.skipIf(SO_HF_URL is None, "please set the SO_HF_URL environment variable")
class WriteTest(unittest.TestCase):
    """Write to the repository given by SO_HF_URL, then clean up."""

    key = None

    def tearDown(self):
        """Remove the key created by the test."""
        if self.key is not None:
            huggingface_hub.HfFileSystem().rm(self.key)

    def write_read(self, suffix, content, write_mode, read_mode):
        """Write content to a temporary key, read it back and return what was read."""
        self.key = f"{SO_HF_URL}/smart_open_test{suffix}"
        with smart_open.open(self.key, write_mode) as fout:
            fout.write(content)
        with smart_open.open(self.key, read_mode) as fin:
            return fin.read()

    def test_write_read_text(self):
        """Round-trip text through the hub."""
        assert self.write_read(".txt", "hello\nworld\n", "w", "r") == "hello\nworld\n"

    def test_write_read_binary(self):
        """Round-trip bytes through the hub."""
        assert self.write_read(".bin", b"hello world", "wb", "rb") == b"hello world"

    def test_write_read_gzip(self):
        """Round-trip text through the hub with transparent gzip."""
        assert self.write_read(".txt.gz", "hello\nworld\n", "w", "r") == "hello\nworld\n"
