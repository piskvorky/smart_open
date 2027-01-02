#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

import gc
import http.server
import socket
import sys
import threading
import traceback

import pytest
import requests
import responses
import urllib3

import smart_open.webhdfs


@pytest.mark.parametrize(
    "uri",
    [
        "webhdfs://namenode:50070/../../jmx",
        "webhdfs://namenode:50070/a/../../../conf",
        "webhdfs://namenode:50070/..;param/..;param/jmx",
        "http://namenode:50070/webhdfs/v1/../../jmx",
        "http://namenode:50070/webhdfs/v1/%2e%2e/%2e%2e/jmx",
        "http://namenode:50070/webhdfs/v1/a/..%2f..%2fjmx",
    ],
)
@pytest.mark.parametrize("mode", ["rb", "wb"])
@responses.activate
def test_rejects_parent_directory_traversal(uri, mode):
    """Reject ``..`` segments, which requests resolves out of /webhdfs/v1, before any request."""
    with pytest.raises(ValueError, match="parent directory reference not allowed"):
        smart_open.webhdfs.open(uri, mode)
    assert not responses.calls


@pytest.mark.parametrize("mode", ["rb", "wb"])
def test_rejected_path_hides_token(mode):
    """The message names the path, but not the delegation token in the query."""
    with pytest.raises(ValueError, match="parent directory reference not allowed") as excinfo:
        smart_open.webhdfs.open("webhdfs://namenode:50070/../file?delegation=hunter2", mode)
    assert str(excinfo.value).endswith("'http://namenode:50070/webhdfs/v1/../file'")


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


@pytest.mark.parametrize(
    ("uri", "url"),
    [
        ("webhdfs://namenode:50070/dir/file..txt", "http://namenode:50070/webhdfs/v1/dir/file..txt"),
        ("webhdfs://namenode:50070/dir/..\\..\\file", "http://namenode:50070/webhdfs/v1/dir/..%5C..%5Cfile"),
        ("webhdfs://namenode:50070/file?user.name=alice", "http://namenode:50070/webhdfs/v1/file"),
        ("webhdfs://namenode:50070/dir/a#b.txt", "http://namenode:50070/webhdfs/v1/dir/a%23b.txt"),
        (
            "webhdfs://alice@namenode:50070/file?a=1#2",
            "http://namenode:50070/webhdfs/v1/file?a=1%232&user.name=alice",
        ),
    ],
    ids=["dots_in_name", "backslash_in_name", "user_name_without_username", "hash_in_name", "hash_in_query"],
)
@responses.activate
def test_allows_paths_and_parameters_that_stay_put(uri, url):
    """Dots, backslashes and hashes are part of a name, and user.name is the only user without a username in the URI."""
    responses.add(responses.GET, url.partition("?")[0], body=b"hello")
    with smart_open.webhdfs.open(uri, "rb") as fin:
        assert responses.calls[0].request.url.startswith(url)
        assert fin.read() == b"hello"


@pytest.mark.parametrize(
    ("webhdfs_uri", "http_uri"),
    [
        ("webhdfs://host:14000/path/file", "http://host:14000/webhdfs/v1/path/file"),
        ("webhdfs://host:14000/path/file?a=1", "http://host:14000/webhdfs/v1/path/file?a=1"),
        ("webhdfs://user@host:14000/path", "http://host:14000/webhdfs/v1/path?user.name=user"),
        ("webhdfs://user@host:14000/path?a=1", "http://host:14000/webhdfs/v1/path?a=1&user.name=user"),
        ("webhdfs://[::1]:14000/path", "http://[::1]:14000/webhdfs/v1/path"),
        ("webhdfs://a%40b@host:14000/path", "http://host:14000/webhdfs/v1/path?user.name=a%40b"),
    ],
)
def test_convert_to_http_uri(webhdfs_uri, http_uri):
    """Move the username to the query, and keep the host, path and query."""
    assert smart_open.webhdfs._convert_to_http_uri(webhdfs_uri) == http_uri


@pytest.mark.parametrize(
    ("name", "sent"),
    [
        ("a%3Ab", "a%253Ab"),
        ("a%b", "a%25b"),
        ("..%2f..%2fjmx", "..%252f..%252fjmx"),
        ("%2e%2e", "%252e%252e"),
    ],
)
@responses.activate
def test_percent_sign_is_part_of_the_name(name, sent):
    """Escape a percent sign, so the name that the server decodes is the one in the URI."""
    responses.add(responses.GET, f"http://namenode:50070/webhdfs/v1/dir/{sent}", body=b"hello")
    with smart_open.webhdfs.open(f"webhdfs://namenode:50070/dir/{name}?a=%23", "rb") as fin:
        assert responses.calls[0].request.url == (
            f"http://namenode:50070/webhdfs/v1/dir/{sent}?a=%23&op=OPEN&offset=0"
        )
        assert fin.name == name


@responses.activate
def test_failed_last_part_is_uploaded_once():
    """Mark the writer closed when close() raises, because closing it again would append the last part again."""
    url, datanode = "http://namenode:50070/webhdfs/v1/file", "http://datanode:50075/webhdfs/v1/file"
    for method in (responses.PUT, responses.POST):
        responses.add(method, url, status=307, headers={"location": datanode})
    responses.add(responses.PUT, datanode, status=201)
    responses.add(responses.POST, datanode, status=500)
    with (
        pytest.raises(smart_open.webhdfs.WebHdfsException),
        smart_open.open("webhdfs://namenode:50070/file", "wb") as fout,
    ):
        fout.write(b"hello")
    posts = [call.request for call in responses.calls if call.request.method == "POST"]
    assert [request.body for request in posts if request.body] == [b"hello"]
    assert fout.closed


@pytest.mark.parametrize(("min_part_size", "bodies"), [(5, [b"hello"]), (50, [])])
@responses.activate
def test_failed_with_block_uploads_nothing_more(min_part_size, bodies):
    """Drop the buffered bytes when the block raises, because an append failed or because of the caller's data."""
    url, datanode = "http://namenode:50070/webhdfs/v1/file", "http://datanode:50075/webhdfs/v1/file"
    for method in (responses.PUT, responses.POST):
        responses.add(method, url, status=307, headers={"location": datanode})
    responses.add(responses.PUT, datanode, status=201)
    responses.add(responses.POST, datanode, status=500)
    params = {"min_part_size": min_part_size}
    with (
        pytest.raises((smart_open.webhdfs.WebHdfsException, TypeError)),
        smart_open.open("webhdfs://namenode:50070/file", "wb", transport_params=params) as fout,
    ):
        fout.writelines([b"hello", None])
    posts = [call.request for call in responses.calls if call.request.method == "POST"]
    assert [request.body for request in posts if request.body] == bodies
    assert fout.closed


def test_failed_open_leaves_nothing_to_close(monkeypatch):
    """Let the garbage collector close a writer whose __init__ raised, without an ignored AttributeError."""
    unraisable = []
    monkeypatch.setattr(sys, "unraisablehook", unraisable.append)
    with pytest.raises(ValueError, match="parent directory reference not allowed"):
        smart_open.open("webhdfs://namenode:50070/../file", "wb")
    gc.collect()
    assert not unraisable


@pytest.mark.parametrize("params", [{}, {"timeout": 7}])
@responses.activate
def test_timeout_applies_to_every_request(params):
    """Pass the timeout on to the namenode and to the datanode it redirects to, and wait forever by default."""
    namenode, datanode = "http://namenode:50070/webhdfs/v1/file", "http://datanode:50075/webhdfs/v1/file"
    for method, status in ((responses.PUT, 201), (responses.POST, 200), (responses.GET, 200)):
        responses.add(method, namenode, status=307, headers={"location": datanode})
        responses.add(method, datanode, status=status, body=b"hello" if method == responses.GET else b"")
    with smart_open.open("webhdfs://namenode:50070/file", "wb", transport_params=params) as fout:
        fout.write(b"hello")
    with smart_open.open("webhdfs://namenode:50070/file", "rb", transport_params=params) as fin:
        assert fin.read() == b"hello"
    assert [call.request.req_kwargs["timeout"] for call in responses.calls] == [params.get("timeout")] * 6


@pytest.fixture
def refused_host(monkeypatch):
    """Return the host and port of a server that refuses connections."""
    monkeypatch.setenv("no_proxy", "127.0.0.1")  # a proxy from the environment would answer instead
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]  # nothing listens on it after the block
    return f"127.0.0.1:{port}"


def assert_hides_token(excinfo):
    """Neither the message nor the errors chained to it show the token, but the request still has it."""
    assert "with url: /webhdfs/v1/file (Caused by" in str(excinfo.value)
    assert "hunter" not in "".join(traceback.format_exception(excinfo.value))
    assert "hunter" in excinfo.value.request.url


@pytest.mark.parametrize("mode", ["rb", "wb"])
def test_refused_namenode_hides_token(refused_host, mode):
    """The message names the file, but not the delegation token in its URI."""
    uri = f"webhdfs://{refused_host}/file?delegation=hunter2"  # the traceback shows the line of the call
    with pytest.raises(requests.ConnectionError) as excinfo:
        smart_open.open(uri, mode)
    assert_hides_token(excinfo)


@pytest.mark.parametrize("mode", ["rb", "wb"])
@responses.activate
def test_refused_datanode_hides_token(refused_host, mode):
    """The message is also clean when the redirect of the namenode added the token."""
    datanode = f"http://{refused_host}/webhdfs/v1/file?delegation=hunter2"
    for method in (responses.GET, responses.PUT):
        responses.add(
            method, "http://namenode:50070/webhdfs/v1/file", status=307, headers={"location": datanode}
        )
    responses.add_passthru(datanode)
    with pytest.raises(requests.ConnectionError) as excinfo:
        smart_open.open("webhdfs://namenode:50070/file", mode)
    assert_hides_token(excinfo)


@pytest.mark.parametrize("redirected", [False, True], ids=["namenode", "datanode"])
@responses.activate
def test_refused_append_hides_token(refused_host, redirected):
    """The message of a failed upload does not show the token, whichever of its requests failed."""
    namenode, datanode = "http://namenode:50070/webhdfs/v1/file", "http://datanode:50075/webhdfs/v1/file"
    refused = f"http://{refused_host}/webhdfs/v1/file"
    responses.add(responses.PUT, namenode, status=307, headers={"location": datanode})
    responses.add(responses.PUT, datanode, status=201)
    responses.add(responses.POST, namenode, status=307, headers={"location": f"{refused}?delegation=hunter2"})
    responses.add_passthru(refused)
    fout = smart_open.webhdfs.open(namenode, "wb")
    fout.write(b"hello")
    if not redirected:
        fout._uri = f"{refused}?delegation=hunter2"
    with pytest.raises(requests.ConnectionError) as excinfo:
        fout.close()
    assert_hides_token(excinfo)


@pytest.fixture(params=["content_length", "chunked", "invalid_chunk"])
def interrupted_server(request, monkeypatch):
    """Close the connection in the middle of the body, or send a chunk with an invalid size."""

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            self.send_response(200)
            if request.param != "content_length":
                self.send_header("Transfer-Encoding", "chunked")
                body = b"5\r\nhello\r\n"  # without the last chunk, which is empty
                if request.param == "invalid_chunk":
                    body += b"-5\r\nhello\r\n"  # http.client raises ValueError
            else:
                self.send_header("Content-Length", "100")
                body = b"hello"
            self.end_headers()
            self.wfile.write(body)
            self.close_connection = True

        def log_message(self, *args):
            pass

    monkeypatch.setenv("no_proxy", "127.0.0.1")  # a proxy from the environment cannot reach this server
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
    yield f"webhdfs://127.0.0.1:{server.server_port}/file"
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize(
    "read",
    [
        lambda r: r.read(),
        lambda r: r.read(50),
        lambda r: r.read1(50),
        lambda r: r.readinto(bytearray(50)),
        lambda r: r.readline(),
    ],
    ids=["all", "size", "read1", "readinto", "readline"],
)
def test_read_after_failed_read_raises(interrupted_server, read):
    """Raise on reads after a broken response instead of reading as EOF."""
    with smart_open.open(interrupted_server, "rb") as fin:
        with pytest.raises((urllib3.exceptions.ProtocolError, ValueError)):
            read(fin)
        for _ in range(2):
            with pytest.raises(OSError, match="open it again"):
                read(fin)


@pytest.mark.parametrize(
    ("read", "error"),
    [
        (lambda r: r.read("5"), TypeError),
        (lambda r: r.read(-5), ValueError),
        (lambda r: r.read(2**63), OverflowError),
        (lambda r: r.readinto(b""), TypeError),
    ],
    ids=["type", "value", "overflow", "readinto"],
)
@responses.activate
def test_read_after_invalid_argument(read, error):
    """Keep reading after a call with an invalid argument, which reads nothing."""
    responses.add(responses.GET, "http://namenode:50070/webhdfs/v1/file", body=b"hello")
    with smart_open.open("webhdfs://namenode:50070/file", "rb") as fin:
        with pytest.raises(error):
            read(fin)
        assert fin.read() == b"hello"
