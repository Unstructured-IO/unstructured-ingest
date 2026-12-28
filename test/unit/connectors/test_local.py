from pathlib import Path

import pytest

from unstructured_ingest.processes.connectors.local import LocalIndexer, LocalIndexerConfig


@pytest.mark.parametrize("sibling", [None, "report1.pdf"])
def test_local_indexer_treats_a_single_file_path_literally(tmp_path: Path, sibling: str | None):
    requested = tmp_path / "report[1].pdf"
    requested.write_bytes(b"requested document")
    if sibling:
        (tmp_path / sibling).write_bytes(b"another document")

    indexer = LocalIndexer(index_config=LocalIndexerConfig(input_path=requested))
    files = list(indexer.run())

    assert [file.identifier for file in files] == [str(requested.resolve())]
    assert files[0].source_identifiers.relative_path == requested.name
    assert files[0].metadata.filesize_bytes == requested.stat().st_size
