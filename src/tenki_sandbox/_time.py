from __future__ import annotations

import math
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional

from google.protobuf.duration_pb2 import Duration
from google.protobuf.timestamp_pb2 import Timestamp

from .errors import InvalidArgumentError


def seconds(value: float | int | object | None) -> Optional[float]:
    if value is None:
        return None
    total_seconds = getattr(value, "total_seconds", None)
    if callable(total_seconds):
        return float(total_seconds())
    return float(value)


def duration(value: float | int | object | None) -> Optional[Duration]:
    secs = seconds(value)
    if secs is None:
        return None
    out = Duration()
    out.FromSeconds(int(secs))
    nanos = int((secs - int(secs)) * 1_000_000_000)
    if nanos:
        out.nanos = nanos
    return out


_MAX_RUN_TIMEOUT_MS = 0xFFFF_FFFF


def run_timeout_ms(value: float | int | object | None) -> int:
    """Renders a run budget for the wire; 0 means unbounded, and a positive budget is never 0."""
    secs = seconds(value)
    if secs is None:
        return 0
    if math.isnan(secs):
        raise InvalidArgumentError("timeout must not be NaN")
    if secs <= 0:
        return 0
    if math.isinf(secs):
        return _MAX_RUN_TIMEOUT_MS
    # Floor the shortest decimal for the float, so 1.001 seconds renders 1001 and not 1000.
    return min(max(1, int(Decimal(repr(secs)) * 1000)), _MAX_RUN_TIMEOUT_MS)


def timestamp(value: datetime | None) -> Optional[Timestamp]:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    out = Timestamp()
    out.FromDatetime(value)
    return out


def datetime_from_proto(value: Timestamp | None) -> datetime | None:
    if value is None:
        return None
    return value.ToDatetime(tzinfo=timezone.utc)

