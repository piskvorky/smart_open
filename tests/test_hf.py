import gzip
import io
from unittest.mock import Mock

import pytest

import smart_open
import smart_open.hf

URI = "hf://datasets/username/dataset_name/crime-and-punishment.txt"
CONTENTS = "Душа не по телу, а тело не по душе.\n".encode()  # noqa: RUF001  # Cyrillic fixture


class FakeHubFile(io.BytesIO):
    """Stand-in for the fsspec file object that HfFileSystem.open returns."""

    def close(self):
        """Record what was buffered before closing, like a real upload would."""
        if not self.closed:
            self.uploaded = self.getvalue()
        super().close()


@pytest.fixture
def hub(monkeypatch):
    """Replace HfFileSystem with a mock; return (the mock filesystem, the mock class)."""
    filesystem = Mock(open=Mock(return_value=FakeHubFile(CONTENTS)))
    constructor = Mock(return_value=filesystem)
    monkeypatch.setattr(smart_open.hf.huggingface_hub, "HfFileSystem", constructor)
    return filesystem, constructor


def test_parse_uri():
    """The hf:// URL is kept as-is, path resolution is left to HfFileSystem."""
    assert smart_open.hf.parse_uri(URI) == {"scheme": "hf", "uri": URI}
    parsed = smart_open.parse_uri(URI)
    assert (parsed.scheme, parsed.uri) == ("hf", URI)


def test_read_text(hub):
    """Read text from the hub, transparently decoded."""
    filesystem, constructor = hub
    with smart_open.open(URI, encoding="utf-8") as fin:
        assert fin.read() == CONTENTS.decode()
    filesystem.open.assert_called_once_with(URI, "rb")
    constructor.assert_called_once_with(token=None, endpoint=None)


def test_name_is_the_uri(hub):
    """The stream keeps the full URI as its name, so compression infers from it."""
    _, _ = hub
    with smart_open.open(URI, "rb") as fin:
        assert fin.name == URI


def test_read_compressed(hub):
    """A .gz file on the hub is transparently decompressed."""
    filesystem, _ = hub
    filesystem.open.return_value = FakeHubFile(gzip.compress(CONTENTS))
    with smart_open.open(URI + ".gz", encoding="utf-8") as fin:
        assert fin.read() == CONTENTS.decode()
    assert filesystem.open.call_args[0][1] == "rb"


def test_write(hub):
    """Closing a stream in write mode uploads everything written to it."""
    filesystem, _ = hub
    filesystem.open.return_value = FakeHubFile()
    with smart_open.open(URI, "wb") as fout:
        fout.write(b"hello ")
        fout.write(b"world")
    filesystem.open.assert_called_once_with(URI, "wb")
    assert filesystem.open.return_value.uploaded == b"hello world"


@pytest.mark.parametrize("mode", ["ab", "rb+", "x"])
def test_unsupported_mode(hub, mode):
    """Only plain reads and writes are supported, and we fail before hitting the hub."""
    filesystem, constructor = hub
    with pytest.raises(NotImplementedError, match="not implemented"):
        smart_open.hf.open(URI, mode)
    filesystem.open.assert_not_called()
    constructor.assert_not_called()


def test_token_and_endpoint(hub):
    """Authentication options reach the HfFileSystem constructor."""
    filesystem, constructor = hub
    with smart_open.open(URI, transport_params={"token": "api_token", "endpoint": "https://hub.example.com"}):
        pass
    filesystem.open.assert_called_once_with(URI, "rb")
    constructor.assert_called_once_with(token="api_token", endpoint="https://hub.example.com")


def test_client(hub):
    """A preconfigured HfFileSystem instance is used as-is."""
    _, constructor = hub
    client = Mock(open=Mock(return_value=FakeHubFile(CONTENTS)))
    with smart_open.open(URI, transport_params={"client": client}) as fin:
        assert fin.read() == CONTENTS.decode()
    constructor.assert_not_called()
    client.open.assert_called_once_with(URI, "rb")
