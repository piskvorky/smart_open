import ftplib
import inspect
import socket
from unittest.mock import Mock

import pytest

import smart_open.ftp


@pytest.mark.parametrize("scheme", ["ftp", "ftps"])
@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("report#2.csv", "/dir/report#2.csv"),
        ("report?2.csv", "/dir/report?2.csv"),
        ("report%232.csv", "/dir/report%232.csv"),
        ("report%3F2.csv", "/dir/report%3F2.csv"),
    ],
)
def test_parse_uri_keeps_question_marks_hashes_and_percent_signs(scheme, name, expected):
    """A question mark, a hash or a percent sign is part of the file name."""
    parsed_uri = smart_open.ftp.parse_uri(f"{scheme}://user@host/dir/{name}")
    assert parsed_uri["uri_path"] == expected


def test_percent_encoding(monkeypatch):
    """Decode the user name and the password, and keep a percent sign in the path."""
    connection = Mock()
    monkeypatch.setattr(smart_open.ftp, "FTP", Mock(return_value=connection))
    smart_open.open("ftp://user%3a:pass%40@host/dir/a%3Ab", "rb")
    connection.login.assert_called_once_with("user:", "pass@")
    connection.transfercmd.assert_called_once_with("RETR /dir/a%3Ab")


@pytest.mark.parametrize("operation", ["connect", "login"])
def test_failed_ftp_connection_closes_control_socket(monkeypatch, operation):
    """Release the control socket when connecting or authenticating fails."""
    connection = Mock()
    getattr(connection, operation).side_effect = ftplib.error_perm("denied")  # noqa: S321  # constructing a test exception
    monkeypatch.setattr(smart_open.ftp, "FTP", Mock(return_value=connection))  # mocked FTP construction
    with pytest.raises(ftplib.error_perm, match="denied"):
        smart_open.ftp._connect("host", "user", 21, "password", secure_connection=False)
    connection.close.assert_called_once()


def test_unsupported_ftp_mode_does_not_connect(monkeypatch):
    """Validate a requested file mode before opening a connection."""
    connect = Mock()
    monkeypatch.setattr(smart_open.ftp, "_connect", connect)
    with pytest.raises(NotImplementedError, match="unsupported mode"):
        smart_open.ftp.open("file", "rb+", host="host", user="user")
    connect.assert_not_called()


@pytest.mark.parametrize("operation", ["voidcmd", "transfercmd"])
def test_failed_ftp_transfer_setup_closes_connection(monkeypatch, operation):
    """Release the control socket if the server refuses transfer setup."""
    connection = Mock()
    getattr(connection, operation).side_effect = ftplib.error_perm("transfer denied")  # noqa: S321  # constructing a test exception
    monkeypatch.setattr(smart_open.ftp, "_connect", Mock(return_value=connection))
    with pytest.raises(ftplib.error_perm, match="transfer denied"):
        smart_open.ftp.open("file", "rb", host="host", user="user")
    connection.close.assert_called_once()


@pytest.mark.parametrize("mode", ["wb", "ab"])
def test_failed_upload_reply_raises_on_close(monkeypatch, mode):
    """Raise the final reply of a rejected upload instead of losing data silently."""
    connection = Mock()
    connection.transfercmd.return_value, peer = socket.socketpair()
    connection.voidresp.side_effect = ftplib.error_temp("451 Failure writing to local file.")  # noqa: S321  # constructing a test exception
    monkeypatch.setattr(smart_open.ftp, "_connect", Mock(return_value=connection))
    with (
        peer,
        pytest.raises(ftplib.error_temp, match="451"),
        smart_open.ftp.open("file", mode, host="host", user="user") as fout,
    ):
        fout.write(b"data")
    fout.close()
    connection.voidresp.assert_called_once()
    connection.close.assert_called_once()


def _open_download(monkeypatch, data, **voidresp):
    """Open a download of which the server sends `data` before it closes the data connection."""
    connection = Mock()
    connection.voidresp = Mock(**voidresp)
    connection.transfercmd.return_value, peer = socket.socketpair()
    with peer:
        peer.sendall(data)
    monkeypatch.setattr(smart_open.ftp, "_connect", Mock(return_value=connection))
    return smart_open.ftp.open("file", "rb", host="host", user="user"), connection


@pytest.mark.parametrize(
    "error",
    [
        ftplib.error_temp("426 Connection closed; transfer aborted."),  # noqa: S321  # constructing a test exception
        EOFError(),  # the control connection is gone too
    ],
)
def test_incomplete_download_raises(monkeypatch, error):
    """Raise at EOF when the server reports a broken off transfer, instead of returning part of the file."""
    fin, connection = _open_download(monkeypatch, b"part", side_effect=error)
    with fin:
        with pytest.raises(type(error)):
            fin.read()
        with pytest.raises(type(error)):  # a second read must not pass for EOF
            fin.read()
    connection.voidresp.assert_called_once()
    connection.close.assert_called_once()


def test_complete_download_checks_reply_once(monkeypatch):
    """Read the final reply a single time, however often the caller reads at EOF."""
    fin, connection = _open_download(monkeypatch, b"one\ntwo\n")
    with fin:
        assert list(fin) == [b"one\n", b"two\n"]
        assert fin.read() == b""
        assert fin.read(1) == b""
    connection.voidresp.assert_called_once()


def test_download_closes_data_connection_before_reply(monkeypatch):
    """Some servers, e.g. ProFTPD, send the reply only after the client has closed the data connection."""
    connection = Mock()
    connection.transfercmd.return_value, peer = socket.socketpair()
    monkeypatch.setattr(smart_open.ftp, "_connect", Mock(return_value=connection))
    with peer:
        peer.settimeout(5)
        peer.sendall(b"data")
        peer.shutdown(socket.SHUT_WR)
        connection.voidresp.side_effect = lambda: peer.recv(1)  # times out while the connection is open
        with smart_open.ftp.open("file", "rb", host="host", user="user") as fin:
            assert fin.read() == b"data"
    connection.voidresp.assert_called_once()


def test_download_closed_before_eof_does_not_raise(monkeypatch):
    """Let the caller stop early, which the server also reports as an aborted transfer."""
    error = ftplib.error_temp("426 Connection closed; transfer aborted.")  # noqa: S321  # constructing a test exception
    fin, connection = _open_download(monkeypatch, b"one\ntwo\n", side_effect=error)
    with fin:
        assert fin.readline() == b"one\n"
    connection.voidresp.assert_not_called()
    connection.close.assert_called_once()


def test_supported_transport_params_do_not_warn(monkeypatch, caplog):
    """Pass the documented parameters to the FTP client without logging that they are ignored."""
    ftp_client = Mock()
    monkeypatch.setattr(smart_open.ftp, "FTP", ftp_client)
    transport_params = {"timeout": 5, "source_address": ("127.0.0.1", 0), "encoding": "latin-1"}
    smart_open.ftp.open_uri("ftp://user:pass@host/file", "rb", transport_params)
    ftp_client.assert_called_once_with(**transport_params)
    assert not caplog.records


@pytest.mark.parametrize("name", ["unknown", "host"])
def test_unsupported_transport_params_warn_once(monkeypatch, caplog, name):
    """Ignore a parameter that is unknown or that the URI sets, and log it a single time."""
    ftp_client = Mock()
    monkeypatch.setattr(smart_open.ftp, "FTP", ftp_client)
    smart_open.ftp.open_uri("ftp://user:pass@host/file", "rb", {name: "other"})
    ftp_client.return_value.connect.assert_called_once_with("host", 21)
    assert [record.getMessage() for record in caplog.records] == [
        f"ignoring unsupported keyword arguments: ['{name}']"
    ]


@pytest.mark.parametrize("name", ["timeout", "source_address", "encoding"])
def test_keyword_defaults_match_ftplib(name):
    """Leaving out a keyword argument is the same as not passing it to ftplib."""
    ours, theirs = (inspect.signature(f).parameters[name] for f in (smart_open.ftp.open, ftplib.FTP))
    assert ours.default == theirs.default
