from pathlib import Path

from unstructured_ingest.interfaces import ProcessorConfig
from unstructured_ingest.pipeline.pipeline import Pipeline
from unstructured_ingest.processes.connectors.local import (
    LocalConnectionConfig,
    LocalDownloaderConfig,
    LocalIndexerConfig,
    LocalUploaderConfig,
)
from unstructured_ingest.processes.partitioner import PartitionerConfig


def test_processor_config_can_be_reused_with_multiple_processes(tmp_path: Path):
    """The first run leaves a multiprocessing proxy in ``context.status``; the next one logs it."""
    input_file = tmp_path / "input.txt"
    input_file.write_text("hello")
    context = ProcessorConfig(
        num_processes=2, download_only=True, work_dir=str(tmp_path / "work_dir")
    )

    for _ in range(2):
        Pipeline.from_configs(
            context=context,
            indexer_config=LocalIndexerConfig(input_path=str(input_file)),
            downloader_config=LocalDownloaderConfig(),
            source_connection_config=LocalConnectionConfig(),
            partitioner_config=PartitionerConfig(),
            uploader_config=LocalUploaderConfig(output_dir=str(tmp_path / "output")),
        ).run()
