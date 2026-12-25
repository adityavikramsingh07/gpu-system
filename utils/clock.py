"""One place for the current time. All stored times are UTC without a zone, as plain ISO text."""
from datetime import datetime, timezone


def utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)
