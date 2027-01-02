import logging

logger = logging.getLogger("unstructured_ingest")


def remove_root_handlers(logger: logging.Logger) -> None:
    """Explicitly remove root handlers. Ingest initialization leaves them in place."""
    if logger.root.hasHandlers():
        for handler in logger.root.handlers:
            logger.root.removeHandler(handler)


def ingest_log_streaming_init(level: int) -> None:
    # Root handlers may lack secret masking. Keep ingest records on the package logger.
    logger.propagate = False
    if not any(h.name == "ingest_log_handler" for h in logger.handlers):
        handler = logging.StreamHandler()
        handler.name = "ingest_log_handler"
        formatter = logging.Formatter("%(asctime)s %(processName)-10s %(levelname)-8s %(message)s")
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(level)


def make_default_logger(level: int) -> logging.Logger:
    """Return a custom logger."""
    ingest_log_streaming_init(level)
    return logger
