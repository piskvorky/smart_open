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
        ("report%232.csv", "/dir/report#2.csv"),
        ("report%3F2.csv", "/dir/report?2.csv"),
    ],
)
def test_parse_uri_keeps_question_marks_and_hashes(scheme, name, expected):
    """A question mark or a hash is part of the file name, raw or percent-encoded."""
    parsed_uri = smart_open.ftp.parse_uri(f"{scheme}://user@host/dir/{name}")
    assert parsed_uri["uri_path"] == expected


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
