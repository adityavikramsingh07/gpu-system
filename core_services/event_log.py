"""
core_services/event_log.py
==========================
Small Redis-backed event log shared by the API, the orchestrator and the workers.
The dashboard's live feed reads real events from here.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from functools import lru_cache
from typing import Any, Dict, List, Tuple

import redis

STREAM = "events"


@lru_cache(maxsize=1)
def client() -> redis.Redis:
    return redis.Redis(
        host=os.environ.get("REDIS_HOST", "localhost"),
        port=int(os.environ.get("REDIS_PORT", "6379")),
        db=1,
        decode_responses=True,
    )


def record_event(event: Dict[str, Any]) -> None:
    """Append an event. Never raises: logging must not break a job."""
    try:
        payload = {
            "timestamp":   str(event.get("timestamp") or datetime.utcnow().isoformat()),
            "event_type":  str(event.get("event_type", "event")),
            "severity":    str(event.get("severity", "low")),
            "source":      str(event.get("source_node") or event.get("worker_type") or ""),
            "worker_type": str(event.get("worker_type") or ""),
            "session_id":  str(event.get("session_id", "")),
            "detail":      json.dumps(event.get("detail") or event.get("error_msg") or "", default=str)[:400],
        }
        client().xadd(STREAM, payload, maxlen=1000)
    except Exception:
        pass


def read_events(last_id: str = "$", block_ms: int = 5000, count: int = 50) -> List[Tuple[str, Dict[str, str]]]:
    res = client().xread({STREAM: last_id}, block=block_ms, count=count)
    return res[0][1] if res else []


def recent_events(count: int = 20) -> List[Tuple[str, Dict[str, str]]]:
    return list(reversed(client().xrevrange(STREAM, count=count)))
