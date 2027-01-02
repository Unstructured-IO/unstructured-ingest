from copy import deepcopy

import pytest

from unstructured_ingest.embed.interfaces import (
    AsyncBaseEmbeddingEncoder,
    BaseEmbeddingEncoder,
    EmbeddingConfig,
)
from unstructured_ingest.error import ProviderError


@pytest.mark.parametrize("encoder_cls", [BaseEmbeddingEncoder, AsyncBaseEmbeddingEncoder])
@pytest.mark.parametrize("sizes", [(1, 3), (3, 1), (2, 1)])
async def test_rejects_mismatched_batch_before_assigning_embeddings(mocker, encoder_cls, sizes):
    encoder = encoder_cls(config=EmbeddingConfig(batch_size=2))
    mocker.patch.object(encoder, "get_client")
    # A short response and an oversized response can add up to the expected total.
    responses = [[[float(i)] for i in range(size)] for size in sizes]
    embed_batch = mocker.patch.object(encoder, "embed_batch", side_effect=responses)
    elements = [{"text": text} for text in ("one", "two", "three", "four")]
    original = deepcopy(elements)

    with pytest.raises(ProviderError, match="embeddings for 2"):
        if isinstance(encoder, AsyncBaseEmbeddingEncoder):
            await encoder.embed_documents(elements)
        else:
            encoder.embed_documents(elements)

    assert elements == original
    assert embed_batch.call_count == (1 if sizes[0] != 2 else 2)


@pytest.mark.parametrize("encoder_cls", [BaseEmbeddingEncoder, AsyncBaseEmbeddingEncoder])
async def test_accepts_short_final_batch_and_skips_empty_text(mocker, encoder_cls):
    encoder = encoder_cls(config=EmbeddingConfig(batch_size=2))
    mocker.patch.object(encoder, "get_client")
    mocker.patch.object(encoder, "embed_batch", side_effect=[[[1.0], [2.0]], [[3.0]]])
    elements = [{"text": text} for text in ("one", "", "two", "three")]

    if isinstance(encoder, AsyncBaseEmbeddingEncoder):
        result = await encoder.embed_documents(elements)
    else:
        result = encoder.embed_documents(elements)

    assert [element.get("embeddings") for element in result] == [[1.0], None, [2.0], [3.0]]
