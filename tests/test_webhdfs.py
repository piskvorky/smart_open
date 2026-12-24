#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

import http.server
import threading

import pytest
import responses
import urllib3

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


@pytest.mark.parametrize(
    ("uri", "url"),
    [
        ("webhdfs://namenode:50070/dir/file..txt", "http://namenode:50070/webhdfs/v1/dir/file..txt"),
        ("webhdfs://namenode:50070/dir/..\\..\\file", "http://namenode:50070/webhdfs/v1/dir/..%5C..%5Cfile"),
        ("webhdfs://namenode:50070/file?user.name=alice", "http://namenode:50070/webhdfs/v1/file"),
    ],
    ids=["dots_in_name", "backslash_in_name", "user_name_without_username"],
)
@responses.activate
def test_allows_paths_and_parameters_that_stay_put(uri, url):
    """Dots and backslashes are part of a name, and user.name is the only user without a username in the URI."""
    responses.add(responses.GET, url, body=b"hello")
    with smart_open.webhdfs.open(uri, "rb") as fin:
        assert fin.read() == b"hello"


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
def stalling_server(monkeypatch):
    """Send the start of a body on a real socket, and then nothing for 20 seconds or until the test is over."""
    release = threading.Event()

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", "5")
            self.end_headers()
            self.wfile.write(b"he")
            release.wait(20)

        def log_message(self, *args):
            pass

    monkeypatch.setenv("no_proxy", "127.0.0.1")  # a proxy from the environment cannot reach this server
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"127.0.0.1:{server.server_port}"
    release.set()
    server.shutdown()
    server.server_close()


def test_timeout_applies_to_a_stalled_body(stalling_server):
    """Raise when the rest of the body does not arrive, instead of waiting for it."""
    with (
        smart_open.open(f"webhdfs://{stalling_server}/file", "rb", transport_params={"timeout": 2}) as fin,
        pytest.raises(urllib3.exceptions.ReadTimeoutError),
    ):
        fin.read()
