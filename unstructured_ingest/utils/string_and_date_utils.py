import json
import math
import re
from datetime import datetime, timezone
from typing import Any, Optional, Union

from dateutil import parser

from unstructured_ingest.logger import logger


def json_to_dict(json_string: str) -> Union[str, dict[str, Any]]:
    """Helper function attempts to deserialize json string to a dictionary."""
    try:
        return json.loads(json_string)
    except json.JSONDecodeError:
        # Not necessary an error if it is a path or malformed json
        pass
    try:
        # This is common when single quotes are used instead of double quotes
        return json.loads(json_string.replace("'", '"'))
    except json.JSONDecodeError:
        # Not necessary an error if it is a path
        pass
    return json_string


def ensure_isoformat_datetime(timestamp: Union[datetime, str]) -> str:
    """
    Ensures that the input value is converted to an ISO format datetime string.
    Handles both datetime objects and strings.
    """
    if isinstance(timestamp, datetime):
        return timestamp.isoformat()
    elif isinstance(timestamp, str):
        try:
            # Parse the datetime string in various formats
            dt = parser.parse(timestamp)
            return dt.isoformat()
        except ValueError as e:
            raise ValueError(f"String '{timestamp}' could not be parsed as a datetime.") from e
    else:
        raise TypeError(f"Expected input type datetime or str, but got {type(timestamp)}.")


def truncate_string_bytes(string: str, max_bytes: int, encoding: str = "utf-8") -> str:
    """
    Truncates a string to a specified maximum number of bytes.
    """
    encoded_string = str(string).encode(encoding)
    if len(encoded_string) <= max_bytes:
        return string
    return encoded_string[:max_bytes].decode(encoding, errors="ignore")


def fix_unescaped_unicode(text: str, encoding: str = "utf-8") -> str:
    """
    Fix unescaped Unicode sequences in text.
    """
    try:
        _text: str = json.dumps(text)

        # Pattern to match unescaped Unicode sequences like \\uXXXX
        pattern = r"\\\\u([0-9A-Fa-f]{4})"
        # Replace with properly escaped Unicode sequences \uXXXX
        _text = re.sub(pattern, r"\\u\1", _text)
        _text = json.loads(_text)

        # Encode the text to check for encoding errors
        _text.encode(encoding)
        return _text
    except Exception as e:
        # Return original text if encoding fails; the error text quotes document content
        logger.warning(f"Failed to fix unescaped Unicode sequences: {type(e).__name__}")
        return text


def parse_timestamp(value: Optional[str]) -> Optional[float]:
    """Epoch seconds for an epoch-like or ISO-8601 value, or None if it isn't either.

    ISO-8601 values without an offset are interpreted as UTC. Non-finite values such as "NaN" and
    "inf" are rejected: they are not usable timestamps.

    Parsing is strict by design. ``dateutil.parser`` coerces values like "Monday" into a real
    date, which would make unusable metadata look like a valid timestamp.
    """
    if value is None:
        return None
    try:
        epoch_seconds = float(value)
    except ValueError:
        pass
    else:
        return epoch_seconds if math.isfinite(epoch_seconds) else None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


# Windows FILETIME epoch. Microsoft Graph uses this instant as a null timestamp
# on recovered or unsaved files (issue #517).
_WINDOWS_NULL_FILETIME = (1601, 1, 1, 0, 0, 0, 0)


def safe_timestamp(dt: Optional[datetime]) -> Optional[str]:
    """Epoch seconds as a string, or None when the value is not a real file time.

    ``datetime.timestamp()`` raises OSError or OverflowError for 1601-01-01 on
    platforms whose C mktime rejects it, and otherwise returns a large negative
    epoch. Dates the platform cannot convert raise ValueError. Indexers omit
    all of those instead of aborting the file.
    """
    if dt is None:
        return None
    if (
        dt.year,
        dt.month,
        dt.day,
        dt.hour,
        dt.minute,
        dt.second,
        dt.microsecond,
    ) == _WINDOWS_NULL_FILETIME:
        return None
    try:
        return str(dt.timestamp())
    except (OSError, OverflowError, ValueError):
        return None
