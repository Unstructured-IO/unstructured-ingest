import random

import faker
import pytest

from unstructured_ingest.processes.chunker import Chunker, ChunkerConfig

fake = faker.Faker()


def generate_chunker_config_params() -> dict:
    params = {}
    random_val = random.random()
    if random_val < 0.5:
        params["chunking_strategy"] = fake.word() if random.random() < 0.5 else None
        params["chunk_combine_text_under_n_chars"] = (
            fake.random_int() if random.random() < 0.5 else None
        )
        params["chunk_include_orig_elements"] = fake.boolean() if random.random() < 0.5 else None
        params["chunk_max_characters"] = fake.random_int()
        params["chunk_multipage_sections"] = fake.boolean()
        params["chunk_new_after_n_chars"] = fake.random_int() if random.random() < 0.5 else None
        params["chunk_overlap"] = fake.random_int() if random.random() < 0.5 else None
        params["chunk_overlap_all"] = fake.boolean() if random.random() < 0.5 else None
    if random_val < 0.5:
        params["chunk_by_api"] = True
        params["chunking_endpoint"] = fake.url()
        params["chunk_api_key"] = fake.password()
    else:
        params["chunk_by_api"] = False

    return params


@pytest.mark.parametrize(
    "partition_config_params", [generate_chunker_config_params() for i in range(10)]
)
def test_chunker_config(partition_config_params: dict):
    chunker_config = ChunkerConfig.model_validate(partition_config_params)
    assert chunker_config


@pytest.mark.parametrize(
    "partition_config_params", [generate_chunker_config_params() for i in range(10)]
)
def test_chunker(partition_config_params: dict):
    chunker_config = ChunkerConfig.model_validate(partition_config_params)
    chunker = Chunker(config=chunker_config)
    assert chunker


def test_chunker_config_api_kwargs_use_api_parameter_name():
    # The Unstructured API names this parameter `combine_under_n_chars`; only local chunking
    # renames it to `combine_text_under_n_chars`.
    chunker_config = ChunkerConfig(chunk_combine_text_under_n_chars=100)
    kwargs = chunker_config.to_chunking_kwargs()
    assert kwargs["combine_under_n_chars"] == 100
    assert "combine_text_under_n_chars" not in kwargs


@pytest.mark.parametrize(
    ("name", "field", "value"),
    [
        ("combine_text_under_n_chars", "chunk_combine_text_under_n_chars", 10),
        ("combine_under_n_chars", "chunk_combine_text_under_n_chars", 10),
        ("include_orig_elements", "chunk_include_orig_elements", False),
        ("max_characters", "chunk_max_characters", 1000),
        ("multipage_sections", "chunk_multipage_sections", False),
        ("new_after_n_chars", "chunk_new_after_n_chars", 800),
        ("overlap", "chunk_overlap", 20),
        ("overlap_all", "chunk_overlap_all", True),
    ],
)
def test_chunker_config_accepts_unprefixed_names(name: str, field: str, value):
    chunker_config = ChunkerConfig(chunking_strategy="basic", **{name: value})
    assert getattr(chunker_config, field) == value


def test_chunker_config_prefixed_name_takes_precedence():
    chunker_config = ChunkerConfig(chunk_max_characters=700, max_characters=1000)
    assert chunker_config.chunk_max_characters == 700
