#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

import urllib.parse

import pytest
import responses

import smart_open.webhdfs


@pytest.mark.parametrize(
    "uri",
    [
        "webhdfs://namenode:50070/../../jmx",
        "webhdfs://namenode:50070/a/../../../conf",
        "webhdfs://namenode:50070/%2e%2e/%2e%2e/jmx",
        "webhdfs://namenode:50070/a/..%2f..%2fjmx",
        "webhdfs://namenode:50070/..;param/..;param/jmx",
        "http://namenode:50070/webhdfs/v1/../../jmx",
    ],
)
@pytest.mark.parametrize("mode", ["rb", "wb"])
@responses.activate
def test_rejects_parent_directory_traversal(uri, mode):
    """Reject ``..`` segments, which requests resolves out of /webhdfs/v1, before any request."""
    with pytest.raises(ValueError, match="parent directory reference not allowed"):
        smart_open.webhdfs.open(uri, mode)
    assert not responses.calls


@pytest.mark.parametrize(
    "uri",
    [
        "webhdfs://namenode:50070/path/file?op=GETDELEGATIONTOKEN",
        "webhdfs://namenode:50070/path/file?OP=SETPERMISSION&permission=777",
        "webhdfs://namenode:50070/path/file?offset=123",
        "webhdfs://namenode:50070/path/file?overwrite=false",
        "webhdfs://alice@namenode:50070/path/file?user.name=hdfs",
        "webhdfs://alice@namenode:50070/path/file?USER%2eNAME=hdfs",
        "http://namenode:50070/webhdfs/v1/path/file?op=GETDELEGATIONTOKEN",
    ],
)
@pytest.mark.parametrize("mode", ["rb", "wb"])
@responses.activate
def test_rejects_parameters_smart_open_sets(uri, mode):
    """Reject query parameters that would override the ones smart_open sends, before any request."""
    with pytest.raises(ValueError, match="reserved WebHDFS query parameter"):
        smart_open.webhdfs.open(uri, mode)
    assert not responses.calls


@responses.activate
def test_write_keeps_hash_in_file_name():
    """A hash is part of the file name, so the server must receive it percent-encoded."""
    namenode = "http://namenode:50070/webhdfs/v1/dir/a%23b.txt"
    responses.add(responses.PUT, namenode, status=307, headers={"location": "http://datanode:50075/a"})
    responses.add(responses.PUT, "http://datanode:50075/a", status=201)
    with smart_open.webhdfs.open("webhdfs://namenode:50070/dir/a#b.txt", "wb"):
        pass
    assert urllib.parse.urlsplit(responses.calls[0].request.url).path == "/webhdfs/v1/dir/a%23b.txt"


@pytest.mark.parametrize(
    ("uri", "url"),
    [
        ("webhdfs://namenode:50070/dir/file..txt", "http://namenode:50070/webhdfs/v1/dir/file..txt"),
        ("webhdfs://namenode:50070/dir/..\\..\\file", "http://namenode:50070/webhdfs/v1/dir/..%5C..%5Cfile"),
        ("webhdfs://namenode:50070/file?user.name=alice", "http://namenode:50070/webhdfs/v1/file"),
        ("webhdfs://namenode:50070/dir/a#b.txt", "http://namenode:50070/webhdfs/v1/dir/a%23b.txt"),
    ],
    ids=["dots_in_name", "backslash_in_name", "user_name_without_username", "hash_in_name"],
)
@responses.activate
def test_allows_paths_and_parameters_that_stay_put(uri, url):
    """Dots, backslashes and hashes are part of a name, and user.name is the only user without a username in the URI."""
    responses.add(responses.GET, url, body=b"hello")
    with smart_open.webhdfs.open(uri, "rb") as fin:
        assert fin.read() == b"hello"
