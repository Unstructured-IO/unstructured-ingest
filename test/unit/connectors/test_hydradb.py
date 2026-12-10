import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from test.integration.connectors.utils.constants import DESTINATION_TAG, GRAPH_DB_TAG
from unstructured_ingest.data_types.file_data import (
    FileData,
    FileDataSourceMetadata,
    SourceIdentifiers,
)
from unstructured_ingest.error import ValueError as IngestValueError
from unstructured_ingest.processes.connectors.hydradb import (
    CONNECTOR_TYPE,
    HydraDBUploaderConfig,
    HydraDBUploadStager,
    build_edge_statements,
    build_node_statements,
    document_delete_statements,
    hydradb_node_id,
)
from unstructured_ingest.processes.connectors.neo4j import (
    Label,
    Relationship,
    _Edge,
    _GraphData,
    _Node,
)


def _file_data() -> FileData:
    return FileData(
        identifier="doc-1",
        connector_type=CONNECTOR_TYPE,
        source_identifiers=SourceIdentifiers(filename="notes.txt", fullpath="notes.txt"),
        metadata=FileDataSourceMetadata(date_created="100", date_modified="200"),
    )


def _chunk(element_id: str, text: str | None = "hello", embeddings: list[float] | None = None):
    return _Node(
        id_=element_id,
        properties={
            "id": element_id,
            **({"text": text} if text is not None else {}),
            **({"embeddings": embeddings} if embeddings is not None else {}),
        },
        labels=[Label.CHUNK],
    )


def _document(identifier: str = "doc-1") -> _Node:
    return _Node(
        id_=identifier,
        properties={"name": "notes.txt", "date_created": "100", "date_modified": "200"},
        labels=[Label.DOCUMENT],
    )


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_stager_writes_the_lexical_graph(tmp_path: Path):
    elements = [
        {
            "element_id": "e1",
            "text": "hello",
            "embeddings": [0.25, 0.5],
            "metadata": {"entities": [{"type": "PERSON", "entity": "Ada"}]},
        }
    ]
    elements_path = tmp_path / "elements.json"
    elements_path.write_text(json.dumps(elements))

    staged = HydraDBUploadStager().run(
        elements_filepath=elements_path,
        file_data=_file_data(),
        output_dir=tmp_path,
        output_filename="staged",
    )

    graph = _GraphData.model_validate(json.loads(staged.read_text()))
    labels = {node.main_label for node in graph.nodes}
    assert labels == {Label.DOCUMENT, Label.UNSTRUCTURED_ELEMENT, Label.ENTITY}
    document = next(node for node in graph.nodes if node.main_label is Label.DOCUMENT)
    assert document.id_ == "doc-1"
    assert document.properties["name"] == "notes.txt"
    element = next(node for node in graph.nodes if node.id_ == "e1")
    # The stager keeps the embedding list. The uploader turns it into JSON.
    assert element.properties["embeddings"] == [0.25, 0.5]
    relationships = {
        edge.relationship.value
        if isinstance(edge.relationship, Relationship)
        else edge.relationship
        for edge in graph.edges
    }
    assert Relationship.PART_OF_DOCUMENT.value in relationships
    assert Relationship.HAS_ENTITY.value in relationships
    assert Relationship.ENTITY_TYPE.value in relationships


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_node_id_is_stable_63_bit_and_includes_the_label():
    first = hydradb_node_id("Chunk", "e1")
    assert first == hydradb_node_id("Chunk", "e1")
    assert 0 <= first < 2**63
    assert first != hydradb_node_id("Document", "e1")
    assert first != hydradb_node_id("Chunk", "e2")


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_node_statements_use_integer_ids_static_labels_and_json_embeddings():
    nodes = [
        _document(),
        _chunk("e1", embeddings=[0.25, 0.5]),
        _chunk("e2", text=None),
    ]
    statements = build_node_statements(nodes, batch_size=10)
    queries = [query for query, _ in statements]
    blob = "\n".join(queries)

    assert "SET n +=" not in blob
    assert "$(" not in blob
    assert "setNodeVectorProperty" not in blob
    assert "CREATE CONSTRAINT" not in blob
    assert "CREATE VECTOR" not in blob
    assert any("SET n:Document," in query for query in queries)
    assert any("SET n:Chunk," in query for query in queries)

    by_query = {query: parameters["rows"] for query, parameters in statements}
    chunk_with_text = next(rows for query, rows in by_query.items() if "n.text" in query)
    assert len(chunk_with_text) == 1
    row = chunk_with_text[0]
    assert row["id"] == hydradb_node_id("Chunk", "e1")
    assert isinstance(row["id"], int)
    assert row["key"] == "e1"
    assert row["text"] == "hello"
    assert row["embeddings"] == json.dumps([0.25, 0.5])
    assert all(not isinstance(value, list) for value in row.values())

    bare_chunk = next(rows for query, rows in by_query.items() if query.endswith("n.key = row.key"))
    assert bare_chunk == [{"id": hydradb_node_id("Chunk", "e2"), "key": "e2"}]


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_node_statements_split_on_batch_size():
    nodes = [_chunk(f"e{i}", text=None) for i in range(3)]
    statements = build_node_statements(nodes, batch_size=2)
    sizes = [len(parameters["rows"]) for _, parameters in statements]
    assert sizes == [2, 1]


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_edge_statements_are_directed_create_and_quote_odd_types():
    document = _document()
    chunk = _chunk("e1", text=None)
    entity = _Node(id_="Ada", properties={"id": "Ada"}, labels=[Label.ENTITY])
    edges = [
        _Edge(source=chunk, destination=document, relationship=Relationship.PART_OF_DOCUMENT),
        _Edge(source=chunk, destination=entity, relationship=Relationship.HAS_ENTITY),
        _Edge(source=entity, destination=entity, relationship="rel-type"),
    ]
    statements = build_edge_statements(edges, batch_size=10)
    queries = {query for query, _ in statements}

    part_of = next(query for query in queries if "PART_OF_DOCUMENT" in query)
    assert "MERGE" not in part_of
    assert "CREATE (a {id: row.source})-[:PART_OF_DOCUMENT]->(b {id: row.destination})" in part_of
    assert "--" not in part_of

    quoted = next(query for query in queries if "rel-type" in query)
    assert "-[:`rel-type`]->" in quoted

    rows = next(parameters["rows"] for query, parameters in statements if "HAS_ENTITY" in query)
    assert rows == [
        {
            "source": hydradb_node_id("Chunk", "e1"),
            "destination": hydradb_node_id("Entity", "Ada"),
        }
    ]


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_edge_type_outside_the_subset_is_refused():
    document = _document()
    entity = _Node(id_="Ada", properties={"id": "Ada"}, labels=[Label.ENTITY])
    edges = [_Edge(source=entity, destination=document, relationship="worked for")]
    with pytest.raises(IngestValueError, match="worked for"):
        build_edge_statements(edges, batch_size=10)


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_delete_statements_are_directed():
    statements = document_delete_statements("doc-1")
    document_id = hydradb_node_id(Label.DOCUMENT.value, "doc-1")
    assert statements == [
        (
            "MATCH (d:Document {id: $id})<-[:PART_OF_DOCUMENT]-(m) DETACH DELETE m",
            {"id": document_id},
        ),
        (
            "MATCH (d:Document {id: $id}) DETACH DELETE d",
            {"id": document_id},
        ),
    ]
    blob = statements[0][0]
    assert "--(" not in blob
    assert "|" not in blob


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_batch_size_cannot_exceed_1024():
    HydraDBUploaderConfig(batch_size=1024)
    with pytest.raises(ValidationError):
        HydraDBUploaderConfig(batch_size=1025)
    with pytest.raises(IngestValueError):
        build_node_statements([], batch_size=1025)


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_uploader_does_not_send_unsupported_cypher():
    source = (
        Path(__file__).parents[3] / "unstructured_ingest/processes/connectors/hydradb.py"
    ).read_text()
    for forbidden in (
        "execute_query",
        "execute_write",
        "begin_transaction",
        "setNodeVectorProperty",
        "CREATE CONSTRAINT",
        "CREATE VECTOR",
        "SET n +=",
        "RETURN *",
    ):
        assert forbidden not in source


@pytest.mark.tags(DESTINATION_TAG, CONNECTOR_TYPE, GRAPH_DB_TAG)
def test_destination_is_registered():
    import unstructured_ingest.processes.connectors  # noqa: F401
    from unstructured_ingest.processes.connector_registry import destination_registry

    entry = destination_registry[CONNECTOR_TYPE]
    assert entry.uploader_config is HydraDBUploaderConfig
    assert entry.upload_stager is HydraDBUploadStager
    assert entry.location_identity == ("connector_config.database",)
    assert entry.supports_recursion is False
    schema = entry.connection_config.model_json_schema()
    assert schema["properties"]["database"]["default"] == "default"
    assert schema["properties"]["database"].get("x-runtime-eligible") is True
