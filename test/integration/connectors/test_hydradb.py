import json
import shutil
import time
import uuid
from datetime import datetime
from pathlib import Path

import pytest
from neo4j import AsyncGraphDatabase, GraphDatabase
from neo4j.exceptions import ServiceUnavailable
from pytest_check import check

from test.integration.connectors.utils.constants import DESTINATION_TAG, GRAPH_DB_TAG
from test.integration.connectors.utils.docker import container_context
from unstructured_ingest.data_types.file_data import (
    FileData,
    FileDataSourceMetadata,
    SourceIdentifiers,
)
from unstructured_ingest.error import DestinationConnectionError
from unstructured_ingest.processes.connectors.hydradb import (
    CONNECTOR_TYPE,
    HydraDBAccessConfig,
    HydraDBConnectionConfig,
    HydraDBUploader,
    HydraDBUploaderConfig,
    HydraDBUploadStager,
    hydradb_node_id,
)
from unstructured_ingest.processes.connectors.neo4j import Label, Relationship
from unstructured_ingest.utils.chunking import elements_from_base64_gzipped_json

# Published local-development token from the HydraDB "Run with Docker" recipe.
TOKEN = "local-development-token-32-bytes"
USERNAME = "neo4j"
URI = "bolt://127.0.0.1:7687"
DATABASE = "default"

EXPECTED_DOCUMENT_COUNT = 1


@pytest.fixture(autouse=True, scope="module")
def _hydradb_server():
    # Directly under /tmp, not a 0700 pytest directory: the container is uid
    # 10001 and has to traverse the path to read the token and write the store.
    root = Path("/tmp/hydradb-ingest-it")
    if root.exists():
        shutil.rmtree(root)
    root.mkdir(mode=0o755)
    store = root / "store"
    store.mkdir(mode=0o777)
    token_file = root / "auth-token"
    token_file.write_text(TOKEN + "\n")
    token_file.chmod(0o644)
    root.chmod(0o755)
    store.chmod(0o777)

    environment = {
        "CLOUD_PROVIDER": "local",
        "LOCAL_PATH": "/data",
        "GRAPH_NAMESPACE": "default",
        "GRAPH_ID": "default",
        "GRAPH_CELL_ID": "cell-0",
        "GRAPH_CELLS": "cell-0",
        "GRAPH_NODE_ID": "node-0",
        "GRAPH_ADVERTISED_BOLT_ADDR": "127.0.0.1:7687",
        "GRAPH_BOLT_NODE_ADDRESSES": "node-0=127.0.0.1:7687",
        "GRAPH_AUTH_TOKEN_FILE": "/run/secrets/auth-token",
        "GRAPH_ALLOW_PLAINTEXT": "true",
    }
    with container_context(
        image="ghcr.io/hydra-db/hydradb:latest",
        environment=environment,
        ports={"7687": "7687"},
        volumes={
            str(store): {"bind": "/data", "mode": "rw"},
            str(token_file): {"bind": "/run/secrets/auth-token", "mode": "ro"},
        },
    ) as container:
        driver = GraphDatabase.driver(uri=URI, auth=(USERNAME, TOKEN), database=DATABASE)
        try:
            wait_for_connection(driver, container)
        finally:
            driver.close()
        yield
    shutil.rmtree(root, ignore_errors=True)


def _uploader(**overrides) -> HydraDBUploader:
    connection = {
        "access_config": HydraDBAccessConfig(token=TOKEN),  # type: ignore
        "username": USERNAME,
        "uri": URI,
        "database": DATABASE,
    }
    connection.update(overrides)
    return HydraDBUploader(
        connection_config=HydraDBConnectionConfig(**connection),
        upload_config=HydraDBUploaderConfig(),
    )


def _file_data(upload_file: Path) -> FileData:
    return FileData(
        identifier="mock-file-data",
        connector_type=CONNECTOR_TYPE,
        source_identifiers=SourceIdentifiers(filename=upload_file.name, fullpath=upload_file.name),
        metadata=FileDataSourceMetadata(
            date_created=str(datetime(2022, 1, 1).timestamp()),
            date_modified=str(datetime(2022, 1, 2).timestamp()),
        ),
    )


@pytest.mark.asyncio
@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
async def test_hydradb_destination(upload_file: Path, tmp_path: Path):
    stager = HydraDBUploadStager()
    uploader = _uploader()
    file_data = _file_data(upload_file)
    staged_filepath = stager.run(
        upload_file,
        file_data=file_data,
        output_dir=tmp_path,
        output_filename=upload_file.name,
    )

    await uploader.run_async(staged_filepath, file_data)
    await validate_uploaded_graph(upload_file, file_data)

    with open(upload_file) as file:
        original_elements = json.load(file)
    retired_element_id = original_elements[0]["element_id"]

    modified_upload_file = tmp_path / f"modified-{upload_file.name}"
    for element in original_elements:
        element["element_id"] = str(uuid.uuid4())
    with open(modified_upload_file, "w") as file:
        json.dump(original_elements, file)

    staged_filepath = stager.run(
        modified_upload_file,
        file_data=file_data,
        output_dir=tmp_path,
        output_filename=modified_upload_file.name,
    )
    await uploader.run_async(staged_filepath, file_data)
    await validate_uploaded_graph(modified_upload_file, file_data)

    driver = AsyncGraphDatabase.driver(uri=URI, auth=(USERNAME, TOKEN), database=DATABASE)
    try:
        retired = await _records(
            driver,
            "MATCH (n:Chunk {id: $id}) RETURN n.key AS key",
            id=hydradb_node_id(Label.CHUNK.value, retired_element_id),
        )
        assert retired == []
    finally:
        await driver.close()


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
class TestPrecheck:
    def test_succeeds(self):
        _uploader().precheck()

    def test_fails_on_invalid_token(self):
        uploader = _uploader()
        uploader.connection_config.access_config.get_secret_value().token = "not-the-token"
        with pytest.raises(DestinationConnectionError, match="AuthError"):
            uploader.precheck()

    def test_fails_on_empty_username(self):
        uploader = _uploader(username="x")
        uploader.connection_config.username = ""
        with pytest.raises(DestinationConnectionError, match="AuthError"):
            uploader.precheck()

    @pytest.mark.parametrize(
        ("uri", "expected_error_msg"),
        [
            ("bolt://localhst:7687", "ServiceUnavailable"),
            ("bolt://127.0.0.1:7699", "ServiceUnavailable"),
        ],
    )
    def test_fails_on_invalid_uri(self, uri: str, expected_error_msg: str):
        uploader = _uploader(uri=uri)
        with pytest.raises(DestinationConnectionError, match=expected_error_msg):
            uploader.precheck()

    def test_fails_on_invalid_database(self):
        uploader = _uploader(database="no-such-graph")
        with pytest.raises(DestinationConnectionError, match="CypherSyntaxError"):
            uploader.precheck()

    def test_accepts_any_non_empty_username(self):
        _uploader(username="not-neo4j").precheck()


def wait_for_connection(driver, container, retries: int = 30, delay_seconds: int = 2):
    attempts = 0
    last_error = None
    while attempts < retries:
        try:
            driver.verify_connectivity()
            with driver.session(database=DATABASE) as session:
                session.run(
                    "MATCH (n:Document {id: $id}) RETURN n.id AS id",
                    id=0,
                ).consume()
            return
        except ServiceUnavailable as exc:
            last_error = exc
            time.sleep(delay_seconds)
            attempts += 1
        except Exception as exc:
            last_error = exc
            time.sleep(delay_seconds)
            attempts += 1
    logs = ""
    try:
        logs = container.logs().decode("utf-8", errors="replace")[-2000:]
    except Exception:
        logs = ""
    pytest.fail(f"Failed to connect to HydraDB: {last_error}\n{logs}")


async def _records(driver, query: str, **parameters):
    session = driver.session(database=DATABASE)
    try:
        cursor = await session.run(query, parameters)
        rows = [record.data() async for record in cursor]
        await cursor.consume()
        return rows
    finally:
        await session.close()


async def _count(driver, query: str) -> int:
    rows = await _records(driver, query)
    return rows[0]["total"]


async def validate_uploaded_graph(upload_file: Path, file_data: FileData):
    with open(upload_file) as file:
        elements = json.load(file)

    for element in elements:
        if "orig_elements" in element["metadata"]:
            element["metadata"]["orig_elements"] = elements_from_base64_gzipped_json(
                element["metadata"]["orig_elements"]
            )
        else:
            element["metadata"]["orig_elements"] = []

    expected_chunks_count = len(elements)
    expected_element_count = len(
        {
            origin_element["element_id"]
            for chunk in elements
            for origin_element in chunk["metadata"]["orig_elements"]
        }
    )

    driver = AsyncGraphDatabase.driver(uri=URI, auth=(USERNAME, TOKEN), database=DATABASE)
    try:
        document_nodes_count = await _count(
            driver, f"MATCH (n:{Label.DOCUMENT.value}) RETURN count(*) AS total"
        )
        chunk_nodes_count = await _count(
            driver, f"MATCH (n:{Label.CHUNK.value}) RETURN count(*) AS total"
        )
        element_nodes_count = await _count(
            driver, f"MATCH (n:{Label.UNSTRUCTURED_ELEMENT.value}) RETURN count(*) AS total"
        )
        with check:
            assert document_nodes_count == EXPECTED_DOCUMENT_COUNT
        with check:
            assert chunk_nodes_count == expected_chunks_count
        with check:
            assert element_nodes_count == expected_element_count

        part_of_document_count = await _count(
            driver,
            f"MATCH ()-[r:{Relationship.PART_OF_DOCUMENT.value}]->(:{Label.DOCUMENT.value}) "
            "RETURN count(*) AS total",
        )
        next_chunk_count = await _count(
            driver,
            f"MATCH (:{Label.CHUNK.value})-[r:{Relationship.NEXT_CHUNK.value}]->"
            f"(:{Label.CHUNK.value}) RETURN count(*) AS total",
        )
        if not check.any_failures():
            with check:
                assert part_of_document_count == expected_chunks_count + expected_element_count
            with check:
                assert next_chunk_count == expected_chunks_count - 1

        sample = next(element for element in elements if element.get("embeddings"))
        rows = await _records(
            driver,
            "MATCH (n:Chunk {id: $id}) RETURN n.key AS key, n.embeddings AS embeddings",
            id=hydradb_node_id(Label.CHUNK.value, sample["element_id"]),
        )
        with check:
            assert rows[0]["key"] == sample["element_id"]
            assert json.loads(rows[0]["embeddings"]) == sample["embeddings"]

        document_rows = await _records(
            driver,
            "MATCH (n:Document {id: $id}) RETURN n.key AS key, n.name AS name",
            id=hydradb_node_id(Label.DOCUMENT.value, file_data.identifier),
        )
        with check:
            assert document_rows[0]["key"] == file_data.identifier
            assert document_rows[0]["name"] == file_data.source_identifiers.filename
    finally:
        await driver.close()
