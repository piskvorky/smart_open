#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

import pytest
import responses

import smart_open
import smart_open.webhdfs


@pytest.mark.parametrize(
    "uri",
    [
        "webhdfs://namenode:50070/../../jmx",
        "webhdfs://namenode:50070/a/../../../conf",
        "webhdfs://namenode:50070/%2e%2e/%2e%2e/jmx",
        "webhdfs://namenode:50070/a/..%2f..%2fjmx",
        "webhdfs://namenode:50070/..;param/..;param/jmx",
        "webhdfs://namenode:50070/..\\..\\jmx",
    ],
)
def test_convert_to_http_uri_rejects_parent_directory_traversal(uri):
    """Reject parent-directory segments that could escape the /webhdfs/v1 prefix."""
    with pytest.raises(ValueError, match="parent directory reference not allowed"):
        smart_open.webhdfs._convert_to_http_uri(uri)


def test_convert_to_http_uri_allows_dots_in_filenames():
    """Allow filenames containing dots that are not parent-directory segments."""
    assert (
        smart_open.webhdfs._convert_to_http_uri("webhdfs://namenode:50070/dir/file..txt?token=1")
        == "http://namenode:50070/webhdfs/v1/dir/file..txt?token=1"
    )


@pytest.mark.parametrize(
    "uri",
    [
        "webhdfs://alice@namenode:50070/path/file?user.name=hdfs",
        "webhdfs://alice@namenode:50070/path/file?USER.NAME=hdfs",
        "webhdfs://alice@namenode:50070/path/file?user%2ename=hdfs",
        "webhdfs://namenode:50070/path/file?op=GETDELEGATIONTOKEN",
        "webhdfs://alice@namenode:50070/path/file?OP=SETPERMISSION&permission=777",
    ],
)
def test_convert_to_http_uri_rejects_conflicting_query_params(uri):
    """Reject op and conflicting user.name query parameters during URI conversion."""
    with pytest.raises(ValueError, match="reserved WebHDFS query parameter"):
        smart_open.webhdfs._convert_to_http_uri(uri)


def test_convert_to_http_uri_allows_query_user_without_uri_username():
    """Allow user.name in the query string when no username is set in the URI authority."""
    assert (
        smart_open.webhdfs._convert_to_http_uri("webhdfs://namenode:50070/path/file?user.name=alice")
        == "http://namenode:50070/webhdfs/v1/path/file?user.name=alice"
    )


@pytest.mark.parametrize(
    ("uri", "mode"),
    [
        ("webhdfs://alice@namenode:50070/data/file?op=GETDELEGATIONTOKEN", "rb"),
        ("webhdfs://alice@namenode:50070/data/file?offset=123", "rb"),
        ("webhdfs://alice@namenode:50070/data/file?user.name=hdfs", "rb"),
        ("webhdfs://alice@namenode:50070/data/file?op=SETPERMISSION&permission=777", "wb"),
        ("webhdfs://alice@namenode:50070/data/file?overwrite=false", "wb"),
        ("webhdfs://namenode:50070/../../jmx", "rb"),
        ("http://namenode:50070/webhdfs/v1/data/file?op=GETDELEGATIONTOKEN", "rb"),
        ("http://namenode:50070/webhdfs/v1/data/file?op=SETPERMISSION", "wb"),
        ("http://namenode:50070/webhdfs/v1/../../jmx", "rb"),
    ],
)
@responses.activate
def test_webhdfs_open_rejects_injected_params_and_traversal(uri, mode):
    """Reject injected control parameters and path traversal before making any HTTP request."""
    with pytest.raises(ValueError, match=r"(reserved WebHDFS query parameter|parent directory reference)"):
        smart_open.webhdfs.open(uri, mode)
    assert len(responses.calls) == 0


@responses.activate
def test_smart_open_webhdfs_read_and_write_still_work():
    """Verify valid WebHDFS read and write operations continue working as expected."""
    read_url = "http://namenode:50070/webhdfs/v1/data/file"
    responses.add(responses.GET, read_url, body=b"hello")
    with smart_open.open("webhdfs://alice@namenode:50070/data/file?token=abc", "rb") as fin:
        assert fin.read() == b"hello"
    assert responses.calls[0].request.url == (
        "http://namenode:50070/webhdfs/v1/data/file?token=abc&user.name=alice&op=OPEN&offset=0"
    )

    responses.reset()
    responses.add(responses.PUT, read_url, status=307, headers={"location": "http://datanode:50075/f"})
    responses.add(responses.PUT, "http://datanode:50075/f", status=201)
    responses.add(responses.POST, read_url, status=307, headers={"location": "http://datanode:50075/f"})
    responses.add(responses.POST, "http://datanode:50075/f", status=200)
    with smart_open.open("webhdfs://alice@namenode:50070/data/file", "wb") as fout:
        fout.write(b"world")
    assert responses.calls[0].request.url in {
        "http://namenode:50070/webhdfs/v1/data/file?user.name=alice&op=CREATE&overwrite=True",
        "http://namenode:50070/webhdfs/v1/data/file?user.name=alice&overwrite=True&op=CREATE",
    }
    assert responses.calls[2].request.url == (
        "http://namenode:50070/webhdfs/v1/data/file?user.name=alice&op=APPEND"
    )
