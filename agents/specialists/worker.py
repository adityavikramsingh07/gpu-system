"""
agents/specialists/worker.py
============================
The worker loop: claim a job from Redis, run the specialist, store the result, or fail it so the
queue retries it and finally moves it to the dead-letter queue.

    python -m agents.specialists.worker --all
    python -m agents.specialists.worker --type geological_expert
"""
from __future__ import annotations

import argparse
import logging
import signal
import threading
import time
import uuid

from agents import specialists as sp
from core_services.dtb import DistributedTaskBroker
from core_services.event_log import client, record_event

logger = logging.getLogger("worker")

SPECIALISTS = {
    cls.worker_type.value: cls
    for cls in vars(sp).values()
    if isinstance(cls, type) and issubclass(cls, sp.BaseDSW) and cls is not sp.BaseDSW
}

HEARTBEAT_TTL_S = 60


def run_worker(worker_type: str, stop: threading.Event) -> None:
    agent = SPECIALISTS[worker_type]()
    broker = DistributedTaskBroker()
    consumer_id = f"{worker_type}-{uuid.uuid4().hex[:6]}"
    logger.info("%s listening", consumer_id)

    while not stop.is_set():
        client().set(f"heartbeat:{worker_type}", consumer_id, ex=HEARTBEAT_TTL_S)
        claimed = broker.claim_next_job(worker_type, consumer_id, block_ms=1000)
        if not claimed:
            continue

        job_id, env = claimed
        job_key = f"{broker.JOB_PREFIX}{job_id}"
        stream_id = broker.redis.hget(job_key, "stream_id")
        attempt = int(broker.redis.hget(job_key, "retry_count") or 0) + 1
        started = time.perf_counter()

        try:
            if env.inject_fault and attempt == 1:
                raise RuntimeError("Injected fault: first attempt fails on purpose")
            result = agent.execute(
                task_id=env.task_id, job_id=job_id, session_id=env.session_id, trace_id=env.trace_id,
                query=env.query, region_focus=env.region_focus, material_focus=env.material_focus,
            )
            if result.status == "failed":
                raise RuntimeError(result.error_message or "specialist failed")

            result.retry_count = attempt - 1
            ms = (time.perf_counter() - started) * 1000
            broker.complete_job(job_id, worker_type, result.model_dump(mode="json"), ms, stream_id)
            record_event({"event_type": "job_completed", "worker_type": worker_type, "session_id": env.session_id,
                          "detail": {"attempt": attempt, "ms": round(ms), "tools": len(result.mcp_calls)}})
        except Exception as e:
            record_event({"event_type": "job_failed", "severity": "medium", "worker_type": worker_type,
                          "session_id": env.session_id, "detail": {"attempt": attempt, "error": str(e)[:200]}})
            will_retry = broker.fail_job(job_id, worker_type, str(e), stream_id)
            record_event({"event_type": "job_requeued" if will_retry else "job_dead_lettered",
                          "severity": "medium" if will_retry else "high", "worker_type": worker_type,
                          "session_id": env.session_id, "detail": {"next_attempt": attempt + 1} if will_retry else {}})


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--type", choices=sorted(SPECIALISTS))
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args()
    if not (args.type or args.all):
        parser.error("use --all or --type <specialist>")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    stop = threading.Event()
    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: stop.set())

    threads = [threading.Thread(target=run_worker, args=(t, stop), daemon=True)
               for t in (sorted(SPECIALISTS) if args.all else [args.type])]
    for t in threads:
        t.start()
    while not stop.wait(1):
        pass
    for t in threads:
        t.join(timeout=3)


if __name__ == "__main__":
    main()
