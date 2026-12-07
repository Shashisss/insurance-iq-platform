# src/common/identifiers.py
"""Run and entity identifiers."""
import uuid
from datetime import datetime, timezone


def now():
    return datetime.now(timezone.utc)


def rid(prefix):
    return f"{prefix}_{now().strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6].upper()}"
