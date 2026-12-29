#
# Copyright (C) 2019 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#

"""Implements I/O streams over FTP."""

from __future__ import annotations

import io
import logging
import ssl
import types
import urllib.parse
from contextlib import ExitStack
from ftplib import FTP, FTP_TLS, error_reply
from typing import IO, TYPE_CHECKING, Any, TypedDict, cast

from smart_open.utils import check_kwargs, safe_urlsplit

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

    from smart_open._typing import TransportParams

logger = logging.getLogger(__name__)

SCHEMES = ("ftp", "ftps")

"""Supported URL schemes."""

DEFAULT_PORT = 21

# ftplib's own default, which follows socket.setdefaulttimeout(), while None waits forever
DEFAULT_TIMEOUT = FTP().timeout  # noqa: S321  # this module's purpose

URI_EXAMPLES = (
    "ftp://username@host/path/file",
    "ftp://username:password@host/path/file",
    "ftp://username:password@host:port/path/file",
    "ftps://username@host/path/file",
    "ftps://username:password@host/path/file",
    "ftps://username:password@host:port/path/file",
)


class _FTPUri(TypedDict):
    scheme: str
    uri_path: str | None
    user: str | None
    host: str | None
    port: int
    password: str | None


def _unquote(text: str | None) -> str | None:
    return text and urllib.parse.unquote(text)


def parse_uri(uri_as_string: str) -> _FTPUri:
    """Parse an ``ftp://`` or ``ftps://`` URI into connection components."""
    split_uri = safe_urlsplit(uri_as_string)
    assert split_uri.scheme in SCHEMES  # noqa: S101  # internal precondition; misuse should crash loudly
    return {
        "scheme": split_uri.scheme,
        "uri_path": _unquote(split_uri.path),
        "user": _unquote(split_uri.username),
        "host": split_uri.hostname,
        "port": int(split_uri.port or DEFAULT_PORT),
        "password": _unquote(split_uri.password),
    }


def open_uri(uri: str, mode: str, transport_params: TransportParams) -> IO[Any]:
    """Open an FTP/FTPS URI using the given mode and transport params."""
    # check against _connect, because open also has the parameters that come from the URI, e.g. the host
    kwargs = check_kwargs(_connect, transport_params)
    parsed_uri: dict[str, Any] = dict(parse_uri(uri))
    uri_path = parsed_uri.pop("uri_path")
    scheme = parsed_uri.pop("scheme")
    secure_conn = scheme == "ftps"
    return open(
        uri_path,
        mode,
        secure_connection=secure_conn,
        **parsed_uri,
        **kwargs,
    )


def _connect(  # noqa: PLR0913  # legacy internal helper; refactor in a dedicated PR
    hostname: str,
    username: str | None,
    port: int,
    password: str | None,
    secure_connection: bool,  # noqa: FBT001  # legacy internal helper
    timeout: float | None = DEFAULT_TIMEOUT,
    source_address: tuple[str, int] | None = None,
    encoding: str = "utf-8",
) -> FTP | FTP_TLS:
    kwargs: dict[str, Any] = {"timeout": timeout, "source_address": source_address, "encoding": encoding}
    ftp: FTP | FTP_TLS
    if secure_connection:
        ssl_context = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH)
        ftp = FTP_TLS(context=ssl_context, **kwargs)  # noqa: S321  # this module's purpose
    else:
        ftp = FTP(**kwargs)  # noqa: S321  # this module's purpose
    with ExitStack() as cleanup:
        cleanup.callback(ftp.close)
        try:
            ftp.connect(hostname, port)
        except Exception:
            logger.exception("Unable to connect to FTP server: try checking the host and port!")
            raise
        try:
            ftp.login(cast("str", username), cast("str", password))
        except error_reply:
            logger.exception("Unable to login to FTP server: try checking the username and password!")
            raise
        if isinstance(ftp, FTP_TLS):
            ftp.prot_p()
        cleanup.pop_all()
    return ftp


class _RawDownload(io.RawIOBase):
    """Reads a download, and checks at EOF that the server sent all of it (like ftplib.retrbinary).

    The data connection closing is all that marks the end of the file, and it also closes when
    the transfer breaks off. Only the reply on the control connection tells the two apart.
    """

    def __init__(self, raw: io.RawIOBase, data_socket: Any, conn: FTP | FTP_TLS) -> None:
        self._raw: Any = raw
        self._data_socket = data_socket
        self._conn = conn
        self._complete = False
        self._error: Exception | None = None

    @property
    def name(self) -> Any:
        """The name of the socket file, which is its file descriptor."""
        return self._raw.name

    def fileno(self) -> int:
        """Return the file descriptor of the data connection."""
        return self._raw.fileno()

    def readable(self) -> bool:
        """Return True; this stream is only for reading."""
        return True

    def readinto(self, b: WriteableBuffer) -> int | None:
        """Read into `b`, and raise at EOF when the transfer did not complete."""
        if self._error is not None:  # keep raising, so a retried read does not pass for EOF
            raise self._error
        if self._complete:
            return 0
        size = self._raw.readinto(b)
        if size == 0 and memoryview(b).nbytes:
            try:
                if isinstance(self._data_socket, ssl.SSLSocket):
                    self._data_socket.unwrap()  # raises when the peer did not end the TLS stream
                # some servers send the reply only after the client has closed the data connection
                self._raw.close()
                self._data_socket.close()
                self._conn.voidresp()
            except Exception as err:
                self._error = err
                raise
            self._complete = True
        return size

    def close(self) -> None:
        """Close the socket file."""
        if not self.closed:
            try:
                self._raw.close()
            finally:
                super().close()


def open(  # noqa: PLR0913  # legacy public API; refactor in a dedicated PR
    path: str | None,
    mode: str = "rb",
    host: str | None = None,
    user: str | None = None,
    password: str | None = None,
    port: int = DEFAULT_PORT,
    secure_connection: bool = False,  # noqa: FBT001, FBT002  # public API
    timeout: float | None = DEFAULT_TIMEOUT,
    source_address: tuple[str, int] | None = None,
    encoding: str = "utf-8",
) -> IO[Any]:
    """Open a file for reading or writing via FTP/FTPS.

    Args:
        path: The path on the remote server.
        mode: Must be "rb" or "wb".
        host: The host to connect to.
        user: The username to use for the connection.
        password: The password for the specified username.
        port: The port to connect to.
        secure_connection: True for FTPS, False for FTP.
        timeout: The timeout in seconds for each socket operation.
            None waits forever. Defaults to `socket.getdefaulttimeout()`.
        source_address: The local (host, port) to connect from.
        encoding: The encoding of file names. Defaults to "utf-8".

    Returns:
        A file-like object for the remote FTP/FTPS file.

    Raises:
        ValueError: If `host` or `user` is not specified.
        NotImplementedError: If `mode` is not supported.

    Note:
        Reading up to the end of the file raises an exception from `ftplib.all_errors`
        when the server did not complete the transfer.
    """
    if not host:
        msg = "you must specify the host to connect to"
        raise ValueError(msg)
    if not user:
        msg = "you must specify the user"
        raise ValueError(msg)
    mode_to_ftp_cmds = {
        "rb": ("RETR", "rb"),
        "wb": ("STOR", "wb"),
        "ab": ("APPE", "wb"),
    }
    try:
        ftp_mode, file_obj_mode = mode_to_ftp_cmds[mode]
    except KeyError as err:
        msg = f"unsupported mode: {mode!r}"
        raise NotImplementedError(msg) from err
    conn = _connect(host, user, port, password, secure_connection, timeout, source_address, encoding)
    with ExitStack() as cleanup:
        cleanup.callback(conn.close)
        conn.voidcmd("TYPE I")
        socket = conn.transfercmd(f"{ftp_mode} {path}")
        cleanup.pop_all()
    fobj: Any
    if ftp_mode == "RETR":
        raw = _RawDownload(socket.makefile("rb", buffering=0), socket, conn)
        fobj = cast("Any", io.BufferedReader(raw))
    else:
        fobj = socket.makefile(cast("Any", file_obj_mode))

    def full_close(self: Any) -> None:
        if self.closed:
            return
        try:
            self.orig_close()
            # uploads are checked here (like ftplib.storbinary) and downloads at EOF, as closing before EOF gets a 426
            if ftp_mode != "RETR":
                if isinstance(self.socket, ssl.SSLSocket):
                    self.socket.unwrap()
                self.socket.close()
                self.conn.voidresp()
        finally:
            self.socket.close()
            self.conn.close()

    fobj.orig_close = fobj.close
    fobj.socket = socket
    fobj.conn = conn
    fobj.close = types.MethodType(full_close, fobj)
    return fobj
