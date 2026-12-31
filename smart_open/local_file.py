#
# Copyright (C) 2020 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
"""Implements the transport for the file:// schema."""

from __future__ import annotations

import builtins
import io
import os.path
import urllib.parse
from typing import IO, TYPE_CHECKING, Any, TypedDict

if TYPE_CHECKING:
    from smart_open._typing import TransportParams

SCHEME = "file"

URI_EXAMPLES = (
    "./local/path/file",
    "~/local/path/file",
    "local/path/file",
    "./local/path/file.gz",
    "file:///home/user/file",
    "file:///home/user/file.bz2",
)


class _LocalUri(TypedDict):
    scheme: str
    uri_path: str


open = io.open


def parse_uri(uri_as_string: str) -> _LocalUri:
    """Parse a ``file://`` URI (or bare local path) into its path component."""
    local_path = extract_local_path(uri_as_string)
    return {"scheme": SCHEME, "uri_path": local_path}


def open_uri(uri_as_string: str, mode: str, transport_params: TransportParams) -> IO[Any]:  # noqa: ARG001  # interface conformance
    """Open a local file URI using the given mode."""
    parsed_uri = parse_uri(uri_as_string)
    return builtins.open(parsed_uri["uri_path"], mode)  # noqa: PTH123  # mirrors builtins.open signature exactly


def extract_local_path(uri_as_string: str) -> str:
    """Return the user-expanded local filesystem path from `uri_as_string`."""
    if uri_as_string.lower().startswith("file://"):
        local_path = uri_as_string[len("file://") :]
        # RFC 8089: an empty authority or "localhost" denotes the local
        # machine, and the path that follows is percent-encoded, e.g. the
        # URI pathlib.Path.as_uri() produces for a name containing a space.
        # Anything else after "file://" keeps its legacy meaning of a
        # (possibly relative) literal path, e.g. "file://data[1].txt" or
        # "file://~/file", so it is neither decoded nor reinterpreted.
        authority, sep, rest = local_path.partition("/")
        if local_path.startswith("/") or (sep and authority.lower() == "localhost"):
            if authority.lower() == "localhost":
                local_path = "/" + rest
            local_path = urllib.parse.unquote(local_path, encoding="utf-8", errors="surrogateescape")
        if os.name == "nt" and local_path.startswith("/") and os.path.splitdrive(local_path[1:])[0]:
            local_path = local_path[1:]
    else:
        local_path = uri_as_string
    return os.path.expanduser(local_path)  # noqa: PTH111  # pathlib collapses leading double slashes; preserve os.path semantics
