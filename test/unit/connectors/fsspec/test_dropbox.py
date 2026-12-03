"""Unit tests for the Dropbox connector's wrap_error redaction."""

from __future__ import annotations

import time
from datetime import datetime, timezone

import pytest
from pydantic import Secret

from unstructured_ingest.error import ProviderError, UserAuthError, UserError
from unstructured_ingest.processes.connectors.fsspec.dropbox import (
    DropboxAccessConfig,
    DropboxConnectionConfig,
    DropboxIndexer,
    DropboxIndexerConfig,
)

_SECRET = "leaked-dropbox-body-abc123XYZ"


@pytest.fixture
def connection_config() -> DropboxConnectionConfig:
    return DropboxConnectionConfig(
        access_config=Secret(DropboxAccessConfig(token="test-token")),
        remote_url="dropbox://test",
    )


def test_dropbox_wrap_error_auth_error_redacts_body(
    connection_config: DropboxConnectionConfig,
):
    pytest.importorskip("dropbox")
    from dropbox.exceptions import AuthError

    error = AuthError("req-123", f"auth failed {_SECRET}")

    with pytest.raises(UserAuthError) as exc_info:
        connection_config.wrap_error(error)

    assert _SECRET not in str(exc_info.value)


def test_dropbox_wrap_error_client_error_redacts_body(
    connection_config: DropboxConnectionConfig,
):
    pytest.importorskip("dropbox")
    from dropbox.exceptions import HttpError

    error = HttpError("req-123", 400, f"bad request {_SECRET}")

    wrapped = connection_config.wrap_error(error)

    assert isinstance(wrapped, UserError)
    assert _SECRET not in str(wrapped)


def test_dropbox_wrap_error_server_error_redacts_body(
    connection_config: DropboxConnectionConfig,
):
    pytest.importorskip("dropbox")
    from dropbox.exceptions import HttpError

    error = HttpError("req-123", 500, f"server exploded {_SECRET}")

    wrapped = connection_config.wrap_error(error)

    assert isinstance(wrapped, ProviderError)
    assert _SECRET not in str(wrapped)


@pytest.fixture
def non_utc_local_timezone(monkeypatch):
    if not hasattr(time, "tzset"):
        pytest.skip("time.tzset is not available on this platform")
    monkeypatch.setenv("TZ", "Europe/Berlin")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def test_dropbox_indexer_metadata_timestamps_are_utc(
    connection_config: DropboxConnectionConfig, non_utc_local_timezone
):
    # The Dropbox SDK returns naive datetimes that are in UTC.
    indexer = DropboxIndexer(
        connection_config=connection_config,
        index_config=DropboxIndexerConfig(remote_url="dropbox://test"),
    )
    file_info = {
        "name": "/folder/file.txt",
        "client_modified": datetime(2023, 6, 22, 0, 36, 2),
        "server_modified": datetime(2023, 6, 22, 0, 40, 0),
    }

    metadata = indexer.get_metadata(file_info=file_info)

    assert metadata.date_created == str(
        datetime(2023, 6, 22, 0, 36, 2, tzinfo=timezone.utc).timestamp()
    )
    assert metadata.date_modified == str(
        datetime(2023, 6, 22, 0, 40, 0, tzinfo=timezone.utc).timestamp()
    )
