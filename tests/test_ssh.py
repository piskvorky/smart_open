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


@mock_ssh
def test_rejected_update_does_not_open_remote_file(mock_connect, get_transport):  # noqa: ARG001  # injected by mock_ssh
    """A compressed update must fail before SFTP truncates or creates the file."""
    with pytest.raises(ValueError, match="unsupported for mode"):
        smart_open.open("ssh://user@some-host/path/file.gz", "w+b")
    get_transport.return_value.open_sftp_client.return_value.open.assert_not_called()


class _HelloSFTP(paramiko.SFTPServerInterface):
    """Serves /hello.txt and nothing else."""

    def open(self, path, flags, attr):
        """Open."""
        if path != "/hello.txt":
            return paramiko.SFTP_NO_SUCH_FILE
        handle = paramiko.SFTPHandle(flags)
        handle.readfile = io.BytesIO(b"hello")
        return handle


class _OneSessionServer(paramiko.ServerInterface):
    """Accepts any password and one open channel at a time, like OpenSSH with MaxSessions 1."""

    def __init__(self, transport):
        self.transport = transport

    def check_auth_password(self, username, password):
        """Accept any login."""
        return paramiko.AUTH_SUCCESSFUL

    def check_channel_request(self, kind, chanid):
        """Refuse a second open channel."""
        if len(self.transport._channels):  # test reaches into private state
            return paramiko.OPEN_FAILED_RESOURCE_SHORTAGE
        return paramiko.OPEN_SUCCEEDED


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
        """Decode the user name and the password, and keep a percent sign in the path."""
        smart_open.open("ssh://user%3a:pass%40@some-host/dir/a%3Ab")
        mock_connect.assert_called_with(
            "some-host", 22, username="user:", password="pass@"
        )  # fixture password kwarg
        assert get_transp_mock().open_sftp_client().open.call_args.args == ("/dir/a%3Ab",)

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

    def serve_ssh(self, host_key, *, accept_logins=False):
        """Return a socket to an in-process SSH server that presents host_key."""
        client_sock, server_sock = socket.socketpair()
        self.addCleanup(client_sock.close)
        server = paramiko.Transport(server_sock)
        self.addCleanup(server.close)
        server.add_server_key(host_key)
        server.set_subsystem_handler("sftp", paramiko.SFTPServer, _HelloSFTP)
        interface = _OneSessionServer(server) if accept_logins else paramiko.ServerInterface()
        server.start_server(event=threading.Event(), server=interface)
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

    def open_hello(self, sock, name="hello.txt", mode="rb"):
        """Open a file on the server behind sock."""
        connect_kwargs = {"sock": sock, "look_for_keys": False, "allow_agent": False}
        with mock.patch("paramiko.RejectPolicy", paramiko.AutoAddPolicy):
            return smart_open.open(
                f"ssh://user:pass@hello-host/{name}",
                mode,
                transport_params={"connect_kwargs": connect_kwargs},
            )

    def test_closed_stream_frees_its_channel(self):
        """A closed stream or a failed open holds no channel, even while something still references it."""
        smart_open.ssh._SSH.clear()  # test reaches into private state
        sock = self.serve_ssh(paramiko.ECDSAKey.generate(), accept_logins=True)

        with self.open_hello(sock) as binary:
            assert binary.read() == b"hello"
        with self.open_hello(sock, mode="r") as text:
            assert text.read() == "hello"
        with pytest.raises(FileNotFoundError) as missing:  # noqa: F841  # keeps the traceback and its frames alive
            self.open_hello(sock, "missing.txt")
        explicit = self.open_hello(sock)
        explicit.close()
        with self.open_hello(sock) as last:
            assert last.read() == b"hello"

    def test_reconnect_after_failed_reconnect(self):
        """A reconnect that fails, like during a server restart, does not break later opens."""
        smart_open.ssh._SSH.clear()  # test reaches into private state
        host_key = paramiko.ECDSAKey.generate()
        self.open_hello(self.serve_ssh(host_key, accept_logins=True)).close()
        (client,) = smart_open.ssh._SSH.values()  # test reaches into private state
        client.get_transport().close()

        server_down, _ = socket.socketpair()
        server_down.close()
        with pytest.raises(OSError):  # noqa: PT011  # the message depends on the platform
            self.open_hello(server_down)

        with self.open_hello(self.serve_ssh(host_key, accept_logins=True)) as fin:
            assert fin.read() == b"hello"

    @mock_ssh
    def test_forked_process_gets_its_own_connection(self, mock_connect, get_transp_mock):
        """A forked worker does not use the connection of its parent, whose transport thread it lacks."""
        smart_open.open("ssh://user:pass@some-host/")
        with mock.patch("os.getpid", return_value=os.getpid() + 1):
            smart_open.open("ssh://user:pass@some-host/")
            smart_open.open("ssh://user:pass@some-host/")
        smart_open.open("ssh://user:pass@some-host/")
        assert mock_connect.call_count == 2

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


@pytest.mark.parametrize("scheme", ["ssh", "scp", "sftp"])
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
    parsed_uri = smart_open.ssh.parse_uri(f"{scheme}://user@host/dir/{name}")
    assert parsed_uri["uri_path"] == expected


if __name__ == "__main__":
    logging.basicConfig(format="%(asctime)s : %(levelname)s : %(message)s", level=logging.DEBUG)
    unittest.main()
