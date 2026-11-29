import logging

from unstructured_ingest.utils.string_and_date_utils import fix_unescaped_unicode

SENTINEL_CHAR = "\ud800"


def test_fix_unescaped_unicode_failure_log_omits_content(caplog):
    text = "SENTINEL_DOC_TEXT_7f3a" + SENTINEL_CHAR
    with caplog.at_level(logging.WARNING, logger="unstructured_ingest"):
        assert fix_unescaped_unicode(text) == text

    records = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert records
    for record in records:
        message = record.getMessage()
        assert "ud800" not in message
        assert "SENTINEL_DOC_TEXT_7f3a" not in message
        assert record.exc_info is None
        assert "ud800" not in (record.exc_text or "")
