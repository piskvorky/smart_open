#
# Copyright (C) 2026 Radim Rehurek <me@radimrehurek.com>
#
# This code is distributed under the terms and conditions
# from the MIT License (MIT).
#
"""Implements file-like objects for reading and writing to/from the Hugging Face Hub.

The paths supported are the ones of ``huggingface_hub.HfFileSystem``, i.e. a
repository of any type (models by default, or ``datasets`` / ``spaces`` /
``buckets``), optionally pinned to a revision with ``@``:

    hf://<repo_id>[@<revision>]/<path/in/repo>
    hf://datasets/<repo_id>[@<revision>]/<path/in/repo>

"""

from __future__ import annotations

import logging
from typing import IO, TYPE_CHECKING, TypedDict

try:
    import huggingface_hub
except ImportError:
    MISSING_DEPS = True

import smart_open.utils
from smart_open import constants

if TYPE_CHECKING:
    from smart_open._typing import TransportParams

logger = logging.getLogger(__name__)

SCHEME = "hf"
"""Supported scheme for the Hugging Face Hub in smart_open endpoint URL"""

URI_EXAMPLES = (
    "hf://datasets/username/dataset_name/file.txt",
    "hf://username/model_name/README.md",
)


class _HFUri(TypedDict):
    scheme: str
    uri: str


def parse_uri(uri_as_str: str) -> _HFUri:
    """Return the Hugging Face Hub URI as a dict with `scheme` and `uri` keys."""
    return {"scheme": SCHEME, "uri": uri_as_str}


def open_uri(uri: str, mode: str, transport_params: TransportParams) -> IO[bytes]:
    """Open a Hugging Face Hub URI using the given mode and transport params."""
    kwargs = smart_open.utils.check_kwargs(open, transport_params)
    return open(uri, mode, **kwargs)


def open(
    uri: str,
    mode: str,
    client: huggingface_hub.HfFileSystem | None = None,
    token: str | None = None,
    endpoint: str | None = None,
) -> IO[bytes]:
    """Open a Hugging Face Hub file for reading or writing.

    Args:
        uri: The hf:// URL to open, e.g. ``hf://datasets/<repo_id>/<path_in_repo>``.
        mode: The mode for opening the file. Must be either "rb" or "wb".
        client: An existing :class:`huggingface_hub.HfFileSystem` instance to
            use, for full control over the configuration (``block_size``,
            ``max_workers``, etc.). When given, `token` and `endpoint` are
            ignored.
        token: Hugging Face token to use, for private repositories and for
            writing. Defaults to the ``HF_TOKEN`` environment variable.
        endpoint: The Hugging Face Hub endpoint to use, e.g. of a self-hosted
            or Enterprise Hub instance. Defaults to ``https://huggingface.co``.

    Returns:
        A file-like object for reading from or writing to the Hugging Face Hub.
        In write mode, the file is uploaded to the hub when the object is closed.

    Raises:
        NotImplementedError: If the requested mode is not supported. Note that
            Hugging Face Hub has no append support, so "ab" fails too.
    """
    if mode not in constants.BINARY_MODES:
        msg = f"Hugging Face Hub support for mode {mode!r} not implemented"
        raise NotImplementedError(msg)

    if client is None:
        client = huggingface_hub.HfFileSystem(token=token, endpoint=endpoint)

    fobj = client.open(uri, mode)
    # smart_open uses `.name` to infer the compression from the file extension
    fobj.name = uri
    return fobj
