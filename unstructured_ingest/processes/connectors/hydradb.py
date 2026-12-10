"""HydraDB destination.

Writes the same lexical graph as the Neo4j destination: a Document, its Chunk
and UnstructuredElement nodes, NEXT_* chains, PART_OF_CHUNK, and optional
Entity nodes. The graph is staged by the Neo4j stager. The upload path is
different because HydraDB speaks a smaller OpenCypher subset over Bolt.

Node ids are caller-supplied non-negative integers, so each Neo4j string id is
hashed with ``hydradb_node_id`` and the original string is stored as ``key``.
Labels are written statically, one label per statement. Properties are
scalars; a list such as an embedding is stored as a JSON string. HydraDB has
no vector index. Each statement auto-commits: Bolt transactions are rejected.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
from collections import defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, AsyncGenerator

from pydantic import Field, Secret

from unstructured_ingest.data_types.file_data import FileData
from unstructured_ingest.error import DestinationConnectionError, ValueError
from unstructured_ingest.interfaces import (
    AccessConfig,
    ConnectionConfig,
    Uploader,
    UploaderConfig,
    UploadStagerConfig,
)
from unstructured_ingest.logger import logger
from unstructured_ingest.processes.connector_registry import (
    DestinationRegistryEntry,
    LocationShape,
)
from unstructured_ingest.processes.connectors.neo4j import (
    Label,
    Neo4jUploadStager,
    Relationship,
    _Edge,
    _GraphData,
    _Node,
)
from unstructured_ingest.utils.data_prep import batch_generator, get_json_data
from unstructured_ingest.utils.dep_check import requires_dependencies

if TYPE_CHECKING:
    from neo4j import AsyncDriver, AsyncSession, Auth

CONNECTOR_TYPE = "hydradb"

# HydraDB rejects a batch above this size. The server error names 1024.
_MAX_BATCH_SIZE = 1024

# Fits in a signed 64-bit integer and stays non-negative. 2**63 itself is
# rejected by the Bolt driver before it is sent.
_ID_MASK = (1 << 63) - 1

# Relationship types HydraDB accepts as an edge-type key. Letters, digits,
# underscore, dot, and hyphen. A space, slash, quote, or non-ASCII character
# is rejected by the server ("invalid edge_type key component").
_EDGE_TYPE_RE = re.compile(r"^[A-Za-z0-9_.-]+$")
_PLAIN_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PROPERTY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_Statement = tuple[str, dict[str, Any]]


def hydradb_node_id(label: str, key: str) -> int:
    """Stable non-negative 63-bit id for one Neo4j string id.

    ``blake2b`` of the label and the key, truncated to 63 bits. The label is
    part of the input so a document and an entity that happen to share a
    string do not become the same node.

    Two different pairs can still hash to the same integer. HydraDB then
    treats them as one node, because ``id`` is the upsert key and there are
    no uniqueness constraints. 63 bits makes that rare for a document graph.
    It is still a collision, not a guarantee.
    """
    digest = hashlib.blake2b(f"{label}\0{key}".encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") & _ID_MASK


def _property_value(value: Any) -> str | int | float | bool:
    """Coerce a staged property to a HydraDB scalar.

    Lists and dicts, including embedding vectors, become a JSON string.
    Non-finite floats become a string too: the server rejects NaN and
    infinity as parameters.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        if value < 0 or value >= 1 << 63:
            return str(value)
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return json.dumps(value)
        return value
    if isinstance(value, str):
        return value
    return json.dumps(value, default=str)


def _node_properties(node: _Node) -> dict[str, str | int | float | bool]:
    """Scalar properties for one node, plus the original string id as ``key``.

    The staged ``id`` property is the same string. It is not written back:
    HydraDB's ``id`` is the integer upsert key and cannot be set to a string.
    A property whose name is not an identifier is kept under ``metadata`` as
    JSON rather than interpolated into the statement.
    """
    properties: dict[str, str | int | float | bool] = {"key": node.id_}
    extra: dict[str, Any] = {}
    for name, value in node.properties.items():
        if name in ("id", "key"):
            continue
        if _PROPERTY_RE.fullmatch(name):
            properties[name] = _property_value(value)
        else:
            extra[name] = value
    if extra:
        properties["metadata"] = json.dumps(extra, default=str)
    return properties


def _edge_type_literal(relationship: str) -> str:
    """A relationship type token that is safe to place in a statement.

    Plain identifiers are written bare. A type that needs ``.`` or ``-``, or
    that starts with a digit, is backtick-quoted. Anything else is refused:
    the batch edge form cannot carry a property, so there is nowhere else to
    put the original name, and inventing a type would merge distinct edges.
    """
    if (
        not relationship
        or _EDGE_TYPE_RE.fullmatch(relationship) is None
        or not any(character.isalnum() for character in relationship)
    ):
        raise ValueError(
            "HydraDB relationship types can only contain ASCII letters, digits, "
            "'_', '.', and '-'. "
            f"Cannot write relationship {relationship!r}."
        )
    if _PLAIN_IDENT_RE.fullmatch(relationship):
        return relationship
    return f"`{relationship}`"


def _check_batch_size(batch_size: int) -> None:
    if not 1 <= batch_size <= _MAX_BATCH_SIZE:
        raise ValueError(
            f"HydraDB batch_size must be from 1 to {_MAX_BATCH_SIZE}, got {batch_size}."
        )


def build_node_statements(nodes: list[_Node], batch_size: int) -> list[_Statement]:
    """One ``UNWIND ... MERGE ... SET n:Label`` statement per label and property set.

    A lone ``MERGE`` of a node is rejected. The batch form is the one that
    creates an edgeless node, and it requires exactly one static label.
    A property-map assignment and a dynamic label are both rejected, so every
    property is named in the statement and rows that do not share a property
    set go in their own statement. Every row has to carry every field the
    statement reads; a missing value cannot be sent as null.
    """
    _check_batch_size(batch_size)
    grouped: dict[tuple[Label, tuple[str, ...]], list[dict[str, Any]]] = defaultdict(list)
    for node in nodes:
        properties = _node_properties(node)
        names = tuple(sorted(properties))
        row = {
            "id": hydradb_node_id(node.main_label.value, node.id_),
            **properties,
        }
        grouped[(node.main_label, names)].append(row)

    statements: list[_Statement] = []
    for (label, names), rows in grouped.items():
        assignments = ", ".join(f"n.{name} = row.{name}" for name in names)
        query = f"UNWIND $rows AS row MERGE (n {{id: row.id}}) SET n:{label.value}, {assignments}"
        for batch in batch_generator(rows, batch_size=batch_size):
            statements.append((query, {"rows": list(batch)}))
    return statements


def build_edge_statements(edges: list[_Edge], batch_size: int) -> list[_Statement]:
    """One ``UNWIND ... CREATE`` statement per relationship type.

    ``UNWIND ... MERGE`` of an edge is rejected. ``UNWIND ... CREATE``
    deduplicates on (source, destination, type), so uploading the same edge
    again does not add a parallel one. The batch form takes no relationship
    properties and no labels in the pattern; nodes are labelled first.
    """
    _check_batch_size(batch_size)
    grouped: dict[str, list[dict[str, int]]] = defaultdict(list)
    for edge in edges:
        relationship = (
            edge.relationship.value
            if isinstance(edge.relationship, Relationship)
            else edge.relationship
        )
        grouped[relationship].append(
            {
                "source": hydradb_node_id(edge.source.main_label.value, edge.source.id_),
                "destination": hydradb_node_id(
                    edge.destination.main_label.value, edge.destination.id_
                ),
            }
        )

    statements: list[_Statement] = []
    for relationship, rows in grouped.items():
        literal = _edge_type_literal(relationship)
        query = (
            "UNWIND $rows AS row "
            f"CREATE (a {{id: row.source}})-[:{literal}]->(b {{id: row.destination}})"
        )
        for batch in batch_generator(rows, batch_size=batch_size):
            statements.append((query, {"rows": list(batch)}))
    return statements


def document_delete_statements(document_key: str) -> list[_Statement]:
    """Replace a previous copy of one document.

    Chunks and elements point at the document with ``PART_OF_DOCUMENT``. An
    undirected match is rejected, and so is a label alternation, so the
    dependents are deleted with one directed match and the document with a
    second. ``DETACH DELETE`` of an id that is not there is a no-op.
    Entity nodes are left in place, as they are in the Neo4j connector.
    """
    document_id = hydradb_node_id(Label.DOCUMENT.value, document_key)
    return [
        (
            "MATCH (d:Document {id: $id})<-[:PART_OF_DOCUMENT]-(m) DETACH DELETE m",
            {"id": document_id},
        ),
        (
            "MATCH (d:Document {id: $id}) DETACH DELETE d",
            {"id": document_id},
        ),
    ]


class HydraDBAccessConfig(AccessConfig):
    token: str = Field(
        min_length=1,
        description="Bearer token. Sent as the Bolt password. Any non-empty username is accepted.",
    )


class HydraDBConnectionConfig(ConnectionConfig):
    access_config: Secret[HydraDBAccessConfig]
    connector_type: str = Field(default=CONNECTOR_TYPE, init=False)
    username: str = Field(
        default="neo4j",
        min_length=1,
        description="Any non-empty username. HydraDB authenticates the token, not this name.",
    )
    uri: str = Field(description="Bolt URI, for example bolt://localhost:7687.")
    database: str = Field(
        default="default",
        min_length=1,
        description="HydraDB graph id. Sent as the Bolt database name.",
        json_schema_extra={"x-runtime-eligible": True},
    )

    @requires_dependencies(["neo4j"], extras="hydradb")
    @asynccontextmanager
    async def get_client(self) -> AsyncGenerator["AsyncDriver", None]:
        from neo4j import AsyncGraphDatabase

        driver = AsyncGraphDatabase.driver(**self._get_driver_parameters())
        logger.info(f"Opened Bolt driver for graph '{self.database}' at {self.uri}.")
        try:
            yield driver
        finally:
            await driver.close()
            logger.info(f"Closed Bolt driver for graph '{self.database}' at {self.uri}.")

    def _get_driver_parameters(self) -> dict:
        return {
            "uri": self.uri,
            "auth": self._get_auth(),
            "database": self.database,
        }

    @requires_dependencies(["neo4j"], extras="hydradb")
    def _get_auth(self) -> "Auth":
        from neo4j import Auth

        token = self.access_config.get_secret_value().token
        return Auth("basic", self.username, token)


class HydraDBUploadStagerConfig(UploadStagerConfig):
    pass


@dataclass
class HydraDBUploadStager(Neo4jUploadStager):
    """Stages the Neo4j lexical graph. Integer ids are applied at upload."""

    upload_stager_config: HydraDBUploadStagerConfig = Field(
        default_factory=HydraDBUploadStagerConfig, validate_default=True
    )


class HydraDBUploaderConfig(UploaderConfig):
    batch_size: int = Field(
        default=1000,
        ge=1,
        le=_MAX_BATCH_SIZE,
        description=(
            "Nodes or relationships per statement. HydraDB rejects a batch larger than 1024."
        ),
    )


@dataclass
class HydraDBUploader(Uploader):
    upload_config: HydraDBUploaderConfig
    connection_config: HydraDBConnectionConfig
    connector_type: str = CONNECTOR_TYPE

    @DestinationConnectionError.wrap
    def precheck(self) -> None:
        async def verify() -> None:
            async with self.connection_config.get_client() as client:
                await client.verify_connectivity()
                # verify_connectivity does not select a graph. A bad graph id
                # only shows up when a statement runs. This read matches
                # nothing on an empty graph and fails closed on an unknown one.
                session = client.session(database=self.connection_config.database)
                try:
                    cursor = await session.run(
                        "MATCH (n:Document {id: $id}) RETURN n.id AS id",
                        id=0,
                    )
                    await cursor.consume()
                finally:
                    await session.close()

        asyncio.run(verify())

    def is_async(self) -> bool:
        return True

    async def run_async(self, path: Path, file_data: FileData, **kwargs: Any) -> None:  # type: ignore
        graph_data = _GraphData.model_validate(get_json_data(path))
        async with self.connection_config.get_client() as client:
            session = client.session(database=self.connection_config.database)
            try:
                await self._delete_document(file_data, session)
                await self._write_nodes(graph_data, session)
                await self._write_edges(graph_data, session)
            finally:
                await session.close()

    async def _delete_document(self, file_data: FileData, session: "AsyncSession") -> None:
        logger.info(f"Deleting previous graph for record '{file_data.identifier}', if present.")
        for query, parameters in document_delete_statements(file_data.identifier):
            await _run(session, query, parameters)

    async def _write_nodes(self, graph_data: _GraphData, session: "AsyncSession") -> None:
        statements = build_node_statements(
            graph_data.nodes, batch_size=self.upload_config.batch_size
        )
        logger.info(f"Writing {len(graph_data.nodes)} nodes in {len(statements)} statements.")
        for query, parameters in statements:
            await _run(session, query, parameters)

    async def _write_edges(self, graph_data: _GraphData, session: "AsyncSession") -> None:
        statements = build_edge_statements(
            graph_data.edges, batch_size=self.upload_config.batch_size
        )
        logger.info(f"Writing {len(graph_data.edges)} edges in {len(statements)} statements.")
        for query, parameters in statements:
            await _run(session, query, parameters)


async def _run(session: "AsyncSession", query: str, parameters: dict[str, Any]) -> None:
    # Auto-commit. Opening a Bolt transaction is rejected by the server.
    cursor = await session.run(query, parameters)
    await cursor.consume()


hydradb_destination_entry = DestinationRegistryEntry(
    connection_config=HydraDBConnectionConfig,
    upload_stager=HydraDBUploadStager,
    upload_stager_config=HydraDBUploadStagerConfig,
    uploader=HydraDBUploader,
    uploader_config=HydraDBUploaderConfig,
    location_shape=LocationShape.OTHER,
    location_identity=("connector_config.database",),
    supports_recursion=False,
)
