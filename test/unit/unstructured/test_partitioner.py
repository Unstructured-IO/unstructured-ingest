from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from unstructured.documents.elements import ElementMetadata, Image

from unstructured_ingest.processes.partitioner import Partitioner, PartitionerConfig


@pytest.mark.parametrize(
    ("options", "global_dir"),
    [
        ({"extract_image_block_types": ["Image", "Table"]}, False),
        ({"extract_images_in_pdf": True}, True),
    ],
)
def test_local_figures_do_not_overwrite_another_document(
    tmp_path, monkeypatch, options, global_dir
):
    monkeypatch.chdir(tmp_path)
    work_dir = tmp_path / "working"
    monkeypatch.setattr(
        "unstructured.partition.utils.config.env_config",
        SimpleNamespace(GLOBAL_WORKING_DIR_ENABLED=global_dir, GLOBAL_WORKING_PROCESS_DIR=work_dir),
    )

    def partition(filename, extract_image_block_output_dir=None, **kwargs):
        # The local partitioner numbers figures independently for each document.
        target = Path(extract_image_block_output_dir or "figures") / "figure-3-2.jpg"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(Path(filename).read_bytes())
        return [Image(text="", metadata=ElementMetadata(image_path=str(target)))]

    monkeypatch.setattr("unstructured.partition.auto.partition", partition)
    partitioner = Partitioner(config=PartitionerConfig(additional_partition_args=options))

    paths = []
    for folder in ("first", "second"):
        source = tmp_path / folder / "report.pdf"
        source.parent.mkdir()
        source.write_bytes(folder.encode())
        elements = partitioner.run(source)
        paths.append(Path(elements[0]["metadata"]["image_path"]))

    assert [path.read_bytes() for path in paths] == [b"first", b"second"]
    root = work_dir if global_dir else tmp_path
    assert all(path.is_relative_to(root / "figures") for path in paths)
    assert partitioner.config.additional_partition_args == options


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"extract_image_block_types": ["Image"], "extract_image_block_to_payload": True},
        {"extract_image_block_types": ["Table"], "extract_image_block_output_dir": "custom"},
    ],
)
def test_local_partition_preserves_other_output_options(tmp_path, monkeypatch, options):
    partition = Mock(return_value=[])
    monkeypatch.setattr("unstructured.partition.auto.partition", partition)
    partitioner = Partitioner(config=PartitionerConfig(additional_partition_args=options))

    partitioner.run(tmp_path / "report.pdf")

    assert partition.call_args.kwargs.get("extract_image_block_output_dir") == options.get(
        "extract_image_block_output_dir"
    )
