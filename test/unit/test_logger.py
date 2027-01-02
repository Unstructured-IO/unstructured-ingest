import io
import logging

import pytest

from unstructured_ingest.logger import ingest_log_streaming_init, logger, make_default_logger


@pytest.mark.parametrize("initialize", [ingest_log_streaming_init, make_default_logger])
def test_initializing_ingest_preserves_application_logging(initialize, monkeypatch, caplog, capsys):
    output = io.StringIO()
    host_handler = logging.StreamHandler(output)
    monkeypatch.setattr(logging.root, "handlers", [host_handler])
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "propagate", True)

    with caplog.at_level(logging.INFO, logger=logger.name):
        initialize(logging.INFO)
        initialize(logging.DEBUG)
        logging.getLogger("application").warning("application event")
        logger.debug("ingest event")

    assert logging.root.handlers == [host_handler]
    assert output.getvalue().splitlines() == ["application event"]
    assert capsys.readouterr().err.count("ingest event") == 1
