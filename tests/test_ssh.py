import gzip
import io
import logging
import os
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import paramiko
import pytest
from paramiko import SSHException

import smart_open.ssh

_TEST_DATA_PATH = os.path.join(os.path.dirname(__file__), "test_data")  # noqa: PTH118, PTH120  # test fixture path join; test fixture dirname
_CONFIG_PATH = os.path.join(_TEST_DATA_PATH, "ssh.cfg")  # noqa: PTH118  # test fixture path join


def mock_ssh(func):
    """Mock ssh."""

    def wrapper(*args, **kwargs):
        smart_open.ssh._SSH.clear()  # test reaches into private state
        return func(*args, **kwargs)

    return mock.patch("paramiko.SSHClient.get_transport")(mock.patch("paramiko.SSHClient.connect")(wrapper))


class SSHOpen(unittest.TestCase):
    """Tests for opening ssh:// URIs."""

    def setUp(self):
        """SetUp."""
        self._cfg_files = smart_open.ssh._SSH_CONFIG_FILES  # test reaches into private state
        smart_open.ssh._SSH_CONFIG_FILES = [_CONFIG_PATH]  # test reaches into private state
        # paramiko's SSHConfig.lookup() tokenizes config values, which evaluates a
        # LazyFqdn whose __str__ calls socket.getfqdn(). That triggers a reverse DNS
        # lookup that can hang on CI runners (e.g. macos-15), so keep these unit tests
        # hermetic by stubbing it out.
        self._getfqdn_patcher = mock.patch("socket.getfqdn", return_value="localhost")
        self._getfqdn_patcher.start()

    def tearDown(self):
        """TearDown."""
        smart_open.ssh._SSH_CONFIG_FILES = self._cfg_files  # test reaches into private state
        self._getfqdn_patcher.stop()

    @mock_ssh
    def test_open(self, mock_connect, get_transp_mock):
        """Open."""
        smart_open.open("ssh://user:pass@some-host/")
        mock_connect.assert_called_with(
            "some-host", 22, username="user", password="pass"
        )  # fixture password kwarg

    @mock_ssh
    def test_percent_encoding(self, mock_connect, get_transp_mock):
        """Percent encoding."""
        smart_open.open("ssh://user%3a:pass%40@some-host/")
        mock_connect.assert_called_with(
            "some-host", 22, username="user:", password="pass@"
        )  # fixture password kwarg

    @mock_ssh
    def test_open_without_password(self, mock_connect, get_transp_mock):
        """Open without password."""
        smart_open.open("ssh://user@some-host/")
        mock_connect.assert_called_with("some-host", 22, username="user", password=None)

    @mock_ssh
    def test_cache_separates_ports(self, mock_connect, get_transp_mock):
        """Connections to different SSH ports must not share a cached client."""
        smart_open.open("ssh://user@some-host:22/first")
        smart_open.open("ssh://user@some-host:2222/second")
        smart_open.open("ssh://user@some-host:22/third")

        assert mock_connect.call_args_list == [
            mock.call("some-host", 22, username="user", password=None),
            mock.call("some-host", 2222, username="user", password=None),
        ]

    @mock_ssh
    def test_cache_separates_credentials(self, mock_connect, get_transp_mock):
        """A cached client authenticated with one set of credentials must not serve another."""
        smart_open.open("ssh://user:right@some-host/first")
        smart_open.open("ssh://user:wrong@some-host/second")
        smart_open.open(
            "ssh://user@some-host/third", transport_params={"connect_kwargs": {"key_filename": "key"}}
        )
        smart_open.open("ssh://user:right@some-host/fourth")

        assert mock_connect.call_args_list == [
            mock.call("some-host", 22, username="user", password="right"),  # fixture password kwarg
            mock.call("some-host", 22, username="user", password="wrong"),  # fixture password kwarg
            mock.call("some-host", 22, username="user", key_filename="key"),
        ]

    @mock_ssh
    def test_cache_ignores_sock(self, mock_connect, get_transp_mock):
        """A fresh sock per call must reuse the cached client instead of caching a new one."""
        for path in ("first", "second"):
            smart_open.open(
                f"ssh://user@some-host/{path}", transport_params={"connect_kwargs": {"sock": object()}}
            )

        assert mock_connect.call_count == 1

    @mock_ssh
    def test_open_with_transport_params(self, mock_connect, get_transp_mock):
        """Open with transport params."""
        smart_open.open(
            "ssh://user:pass@some-host/",
            transport_params={"connect_kwargs": {"username": "ubuntu", "password": "pwd"}},
        )
        mock_connect.assert_called_with(
            "some-host", 22, username="ubuntu", password="pwd"
        )  # fixture password kwarg

    @mock_ssh
    def test_open_with_key_filename(self, mock_connect, get_transp_mock):
        """Open with key filename."""
        smart_open.open(
            "ssh://user@some-host/",
            transport_params={"connect_kwargs": {"key_filename": "key"}},
        )
        mock_connect.assert_called_with("some-host", 22, username="user", key_filename="key")

    @mock_ssh
    def test_reconnect_after_session_timeout(self, mock_connect, get_transp_mock):
        """Reconnect after session timeout."""
        mock_sftp = get_transp_mock().open_sftp_client()
        get_transp_mock().open_sftp_client.reset_mock()

        def mocked_open_sftp():
            if (
                len(mock_connect.call_args_list) < 2  # test uses inline magic value
            ):  # simulate timeout until second connect()
                yield SSHException("SSH session not active")
            while True:
                yield mock_sftp

        get_transp_mock().open_sftp_client.side_effect = mocked_open_sftp()

        smart_open.open("ssh://user:pass@some-host/")
        mock_connect.assert_called_with(
            "some-host", 22, username="user", password="pass"
        )  # fixture password kwarg
        mock_sftp.open.assert_called_once()

    @mock_ssh
    def test_config_applies_when_all_args_are_passed(self, mock_connect, get_transp_mock):
        """The config applies even when user, password, port and connect_kwargs are all passed, which still win."""
        smart_open.open(
            "ssh://user:pass@another-host:22/", transport_params={"connect_kwargs": {"timeout": 5.0}}
        )
        mock_connect.assert_called_with(
            "another-host-domain.com",
            22,
            username="user",
            password="pass",  # fixture password kwarg
            timeout=5.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_openssh_config(self, mock_connect, get_transp_mock):
        """Open with openssh config."""
        smart_open.open("ssh://another-host/")
        mock_connect.assert_called_with(
            "another-host-domain.com",
            2345,
            username="another-user",
            key_filename=["/path/to/key/file"],
            timeout=20.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_wildcard_config(self, mock_connect, get_transp_mock):
        """Wildcard Host patterns supply connection settings just like exact aliases."""
        smart_open.open("ssh://files.example/data")
        mock_connect.assert_called_once_with("storage.internal", 2222, username="storage-user", password=None)

    @mock_ssh
    def test_shell_metacharacters_in_host(self, mock_connect, get_transp_mock):
        """A host from the URI must not reach Match exec, which runs %h through a shell unquoted."""
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "ssh.cfg"
            config.write_text('Match exec "test %h = never-matches"\n  User nobody\n')
            smart_open.ssh._SSH_CONFIG_FILES = [str(config)]

            with mock.patch("paramiko.config.invoke.run") as run:
                for uri in (
                    "ssh://user@x;touch pwned;/path",
                    "ssh://user@$(id)/path",
                    "ssh://user@-oops/path",
                ):
                    with pytest.raises(ValueError, match="invalid characters"):
                        smart_open.open(uri)
                run.assert_not_called()

                smart_open.open("ssh://user@some-host/path")
                run.assert_called_with("test some-host = never-matches", hide="stdout", warn=True)

    @mock_ssh
    def test_gssapi_options_in_config_are_ignored(self, mock_connect, get_transp_mock):
        """GSSAPI options in the config do not reach connect(); callers pass gss_* in connect_kwargs instead."""
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "ssh.cfg"
            config.write_text("Host *\n  GSSAPIAuthentication yes\n  GSSAPIDelegateCredentials yes\n")
            smart_open.ssh._SSH_CONFIG_FILES = [str(config)]

            smart_open.open("ssh://user@some-host/path")
            mock_connect.assert_called_with("some-host", 22, username="user", password=None)

    @mock_ssh
    def test_unknown_host_keys_rejected_unless_config_opts_out(self, mock_connect, get_transp_mock):
        """Like OpenSSH, unknown host keys are rejected unless StrictHostKeyChecking no in the config accepts them."""
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "ssh.cfg"
            config.write_text("Host lax-host\n  StrictHostKeyChecking no\n")
            smart_open.ssh._SSH_CONFIG_FILES = [str(config)]

            smart_open.open("ssh://user:pass@some-host/path")
            smart_open.open("ssh://user:pass@lax-host/path")
            policies = {key[0]: type(client._policy) for key, client in smart_open.ssh._SSH.items()}
            assert policies == {
                "some-host": paramiko.RejectPolicy,
                "lax-host": smart_open.ssh._AcceptFirstHostKey,
            }

    @mock_ssh
    def test_known_hosts_param_trusts_its_host_keys(self, mock_connect, get_transp_mock):
        """The known_hosts transport param trusts the host keys in that file on top of ~/.ssh/known_hosts."""
        key = paramiko.ECDSAKey.generate()
        with tempfile.TemporaryDirectory() as tmp:
            known_hosts = Path(tmp) / "known_hosts"
            known_hosts.write_text(f"some-host {key.get_name()} {key.get_base64()}\n")

            smart_open.open(
                "ssh://user:pass@some-host/path", transport_params={"known_hosts": str(known_hosts)}
            )
            (client,) = smart_open.ssh._SSH.values()
            assert client._system_host_keys.check("some-host", key)

    def serve_ssh(self, host_key):
        """Return a socket to an in-process SSH server that presents host_key and rejects every login."""
        client_sock, server_sock = socket.socketpair()
        self.addCleanup(client_sock.close)
        server = paramiko.Transport(server_sock)
        self.addCleanup(server.close)
        server.add_server_key(host_key)
        server.start_server(event=threading.Event(), server=paramiko.ServerInterface())
        return client_sock

    def test_accepted_host_key_is_pinned_for_the_process(self):
        """A key accepted under StrictHostKeyChecking accept-new is the only key a later connection accepts."""
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp) / "ssh.cfg"
            config.write_text("Host tofu-host\n  StrictHostKeyChecking accept-new\n")
            smart_open.ssh._SSH_CONFIG_FILES = [str(config)]
            smart_open.ssh._ACCEPTED_HOST_KEYS.clear()  # test reaches into private state
            first_key, other_key = paramiko.ECDSAKey.generate(), paramiko.ECDSAKey.generate()

            def connect(host_key):
                connect_kwargs = {
                    "sock": self.serve_ssh(host_key),
                    "look_for_keys": False,
                    "allow_agent": False,
                }
                smart_open.open(
                    "ssh://user:pass@tofu-host/path", transport_params={"connect_kwargs": connect_kwargs}
                )

            with pytest.raises(paramiko.AuthenticationException):  # past the host key check
                connect(first_key)
            with pytest.raises(paramiko.BadHostKeyException):
                connect(other_key)
            with pytest.raises(paramiko.AuthenticationException):
                connect(first_key)

    def test_rejected_host_key_closes_the_connection(self):
        """A connection rejected at the host key check does not keep its socket and transport thread open."""
        sock = self.serve_ssh(paramiko.ECDSAKey.generate())
        connect_kwargs = {"sock": sock, "look_for_keys": False, "allow_agent": False}
        with pytest.raises(SSHException, match="not found in known_hosts"):
            smart_open.open(
                "ssh://user:pass@unknown-host/path", transport_params={"connect_kwargs": connect_kwargs}
            )
        assert sock.fileno() == -1

    @mock_ssh
    def test_password_skips_config_identityfile(self, mock_connect, get_transp_mock):
        """An explicit password is not dropped in favour of a configured IdentityFile."""
        smart_open.open("ssh://user:pass@another-host/")
        assert mock_connect.call_args.kwargs["password"] == "pass"
        assert "key_filename" not in mock_connect.call_args.kwargs

    @mock_ssh
    def test_open_with_openssh_config_override_port(self, mock_connect, get_transp_mock):
        """Open with openssh config override port."""
        smart_open.open("ssh://another-host:22/")
        mock_connect.assert_called_with(
            "another-host-domain.com",
            22,
            username="another-user",
            key_filename=["/path/to/key/file"],
            timeout=20.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_openssh_config_override_port2(self, mock_connect, get_transp_mock):
        """Open with openssh config override port2."""
        smart_open.open("ssh://another-host/", transport_params={"port": 22})
        mock_connect.assert_called_with(
            "another-host-domain.com",
            22,
            username="another-user",
            key_filename=["/path/to/key/file"],
            timeout=20.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_openssh_config_missing_port(self, mock_connect, get_transp_mock):
        """Open with openssh config missing port."""
        smart_open.open("ssh://another-host-missing-port/")
        mock_connect.assert_called_with(
            "another-host-domain.com",
            22,
            username="another-user",
            key_filename=["/path/to/key/file"],
            timeout=20.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_openssh_config_override_user(self, mock_connect, get_transp_mock):
        """Open with openssh config override user."""
        smart_open.open("ssh://new-user@another-host/")
        mock_connect.assert_called_with(
            "another-host-domain.com",
            2345,
            username="new-user",
            key_filename=["/path/to/key/file"],
            timeout=20.0,
            compress=True,
        )

    @mock_ssh
    def test_open_with_prefetch(self, mock_connect, get_transp_mock):
        """Open with prefetch."""
        smart_open.open(
            "ssh://user:pass@some-host/",
            transport_params={"prefetch_kwargs": {"max_concurrent_requests": 3}},
        )
        mock_sftp = get_transp_mock().open_sftp_client()
        mock_fobj = mock_sftp.open()
        mock_fobj.prefetch.assert_called_with(max_concurrent_requests=3)

    @mock_ssh
    def test_open_without_prefetch(self, mock_connect, get_transp_mock):
        """Open without prefetch."""
        smart_open.open("ssh://user:pass@some-host/")
        mock_sftp = get_transp_mock().open_sftp_client()
        mock_fobj = mock_sftp.open()
        mock_fobj.prefetch.assert_not_called()

    @mock_ssh
    def test_failed_prefetch_closes_file_and_sftp_channel(self, mock_connect, get_transp_mock):
        """If prefetch raises, both the opened file and the SFTP client are closed."""
        mock_sftp = get_transp_mock().open_sftp_client()
        mock_fobj = mock_sftp.open()
        mock_fobj.prefetch.side_effect = OSError("prefetch failed")

        with pytest.raises(OSError, match="prefetch failed"):
            smart_open.open("ssh://user:pass@some-host/file", transport_params={"prefetch_kwargs": {}})

        mock_fobj.close.assert_called_once()
        mock_sftp.close.assert_called_once()

    @mock_ssh
    def test_reconnect_after_session_timeout_closes_stale_client(self, mock_connect, get_transp_mock):
        """Dropping a timed-out SSH client from the cache also closes it."""
        mock_sftp = get_transp_mock().open_sftp_client()
        get_transp_mock().open_sftp_client.reset_mock()
        get_transp_mock().open_sftp_client.side_effect = [SSHException("SSH session not active"), mock_sftp]

        with mock.patch("paramiko.SSHClient.close") as mock_close:
            smart_open.open("ssh://user:pass@some-host/file")

        mock_close.assert_called_once()

    @mock_ssh
    def test_reconnect_when_cached_transport_is_none(self, mock_connect, get_transp_mock):
        """A cached client whose transport became None is closed and replaced instead of crashing."""
        smart_open.open("ssh://user:pass@some-host/first")
        get_transp_mock.side_effect = [None, mock.MagicMock()]

        with mock.patch("paramiko.SSHClient.close") as mock_close:
            smart_open.open("ssh://user:pass@some-host/second")

        mock_close.assert_called_once()
        assert mock_connect.call_count == 2

    def serve_sftp(self, files, max_sessions=2):
        """Return ``(client_sock, host_key, closed_events)`` for an in-process Paramiko SFTP server."""

        class _Handle(paramiko.SFTPHandle):
            def __init__(self, data):
                super().__init__(0)
                self.readfile = io.BytesIO(data)

        class _SFTP(paramiko.SFTPServerInterface):
            def open(self, path, flags, attr):
                if path not in files:
                    return paramiko.SFTP_NO_SUCH_FILE
                return _Handle(files[path])

        closed_events = []

        class _TrackedSFTPServer(paramiko.SFTPServer):
            def finish_subsystem(self):
                super().finish_subsystem()
                closed_events[-1].set()

        active_channels = []

        class _Server(paramiko.ServerInterface):
            def check_auth_password(self, username, password):
                return paramiko.AUTH_SUCCESSFUL

            def check_channel_request(self, kind, chanid):
                if kind == "session" and sum(1 for c in active_channels if not c.closed) < max_sessions:
                    return paramiko.OPEN_SUCCEEDED
                return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED

            def check_channel_subsystem_request(self, channel, name):
                if name == "sftp":
                    active_channels.append(channel)
                    closed_events.append(threading.Event())
                    return super().check_channel_subsystem_request(channel, name)
                return False

        client_sock, server_sock = socket.socketpair()
        self.addCleanup(client_sock.close)
        server = paramiko.Transport(server_sock)
        self.addCleanup(server.close)
        host_key = paramiko.ECDSAKey.generate()
        server.add_server_key(host_key)
        server.set_subsystem_handler("sftp", _TrackedSFTPServer, _SFTP)
        server.start_server(event=threading.Event(), server=_Server())
        return client_sock, host_key, closed_events

    def _cleanup_ssh_cache(self):
        for client in list(smart_open.ssh._SSH.values()):
            client.close()
        smart_open.ssh._SSH.clear()

    def test_closing_stream_closes_sftp_channel(self):
        """Closing an SSH stream closes its SFTP channel immediately rather than exhausting MaxSessions."""
        self.addCleanup(self._cleanup_ssh_cache)
        smart_open.ssh._SSH.clear()
        files = {
            "/hello.txt": b"hello world",
            "/hello.txt.gz": gzip.compress(b"compressed hello"),
        }
        client_sock, host_key, closed_events = self.serve_sftp(files, max_sessions=2)

        with tempfile.TemporaryDirectory() as tmp:
            known_hosts = Path(tmp) / "known_hosts"
            known_hosts.write_text(f"sftp-host {host_key.get_name()} {host_key.get_base64()}\n")
            params = {
                "known_hosts": str(known_hosts),
                "connect_kwargs": {"sock": client_sock, "look_for_keys": False, "allow_agent": False},
            }

            # Keep f1..f5 bound in scope so closing must release channels without waiting for GC.
            with smart_open.open("ssh://user:pass@sftp-host/hello.txt", "rb", transport_params=params) as f1:
                assert f1.read() == b"hello world"
            assert closed_events[-1].wait(timeout=5)

            with smart_open.open(
                "ssh://user:pass@sftp-host/hello.txt", "r", encoding="utf-8", transport_params=params
            ) as f2:
                assert f2.read() == "hello world"
            assert closed_events[-1].wait(timeout=5)

            with smart_open.open(
                "ssh://user:pass@sftp-host/hello.txt.gz", "rb", transport_params=params
            ) as f3:
                assert f3.read() == b"compressed hello"
            assert closed_events[-1].wait(timeout=5)

            f4 = smart_open.open("ssh://user:pass@sftp-host/hello.txt", "rb", transport_params=params)
            assert f4.read() == b"hello world"
            f4.close()
            f4.close()
            assert closed_events[-1].wait(timeout=5)

            f5 = None

            def abort_mid_read():
                nonlocal f5
                with smart_open.open(
                    "ssh://user:pass@sftp-host/hello.txt", "r", encoding="utf-8", transport_params=params
                ) as f5:
                    assert f5.read(5) == "hello"
                    msg = "boom"
                    raise RuntimeError(msg)

            with pytest.raises(RuntimeError, match="boom"):
                abort_mid_read()
            assert closed_events[-1].wait(timeout=5)

            with smart_open.ssh.open(
                "/hello.txt", "rb", host="sftp-host", user="user", password="pass", **params
            ) as f6:
                assert f6.read() == b"hello world"
            assert closed_events[-1].wait(timeout=5)

            assert len(closed_events) == 6
            assert all(f.closed for f in (f1, f2, f3, f4, f5, f6))

    def test_failed_open_closes_sftp_channel(self):
        """A failed sftp_client.open (e.g. missing file) closes its SFTP channel instead of leaking it."""
        self.addCleanup(self._cleanup_ssh_cache)
        smart_open.ssh._SSH.clear()
        client_sock, host_key, closed_events = self.serve_sftp({}, max_sessions=1)

        with tempfile.TemporaryDirectory() as tmp:
            known_hosts = Path(tmp) / "known_hosts"
            known_hosts.write_text(f"sftp-host {host_key.get_name()} {host_key.get_base64()}\n")
            params = {
                "known_hosts": str(known_hosts),
                "connect_kwargs": {"sock": client_sock, "look_for_keys": False, "allow_agent": False},
            }

            with pytest.raises(FileNotFoundError):
                smart_open.open("ssh://user:pass@sftp-host/missing.txt", "rb", transport_params=params)
            assert closed_events[-1].wait(timeout=5)

            # A second attempt must succeed in opening a session channel under max_sessions=1.
            with pytest.raises(FileNotFoundError):
                smart_open.open("ssh://user:pass@sftp-host/missing2.txt", "rb", transport_params=params)
            assert closed_events[-1].wait(timeout=5)
            assert len(closed_events) == 2


if __name__ == "__main__":
    logging.basicConfig(format="%(asctime)s : %(levelname)s : %(message)s", level=logging.DEBUG)
    unittest.main()
