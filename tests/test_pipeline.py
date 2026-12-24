"""
Needs Redis on localhost:6379. Run: pytest tests/test_pipeline.py
Uses database 1, like the app, and clears it first.
"""
import os
import subprocess
import sys
import threading
import time

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
os.environ.update(DTB_BACKOFF_SCALE="0.01", FAN_IN_TIMEOUT_S="30", MCP_PORT="8055",
                  MCP_URL="http://127.0.0.1:8055/sse")
for k in ("GOOGLE_API_KEY", "GEMINI_API_KEY"):
    os.environ.pop(k, None)

from core_services.dtb import DistributedTaskBroker, TaskEnvelope          # noqa: E402
from core_services.event_log import client                                 # noqa: E402
from core_services.svb import (SVBAuthFailure, SecureVaultBroker,          # noqa: E402
                               WORKER_SCOPE_POLICY, request_mcp_credentials)


@pytest.fixture(autouse=True)
def clean():
    client().flushdb()


def claim(b, kind):
    job_id, env = b.claim_next_job(kind, "test", block_ms=500)
    return job_id, env, b.redis.hget(b.JOB_PREFIX + job_id, "stream_id")


def test_job_round_trip():
    b = DistributedTaskBroker()
    sent = b.publish(TaskEnvelope(worker_type="fab_locator", query="hello", required_tools=["a"]))
    job_id, env, sid = claim(b, "fab_locator")
    assert (job_id, env.query, env.required_tools) == (sent, "hello", ["a"])
    b.complete_job(job_id, "fab_locator", {"ok": 1}, 5, sid)
    assert b.get_job_result(job_id)["result_data"] == {"ok": 1}


def test_retry_keeps_the_payload_then_dead_letters():
    b = DistributedTaskBroker()
    b.publish(TaskEnvelope(worker_type="fab_locator", query="hello", max_retries=2))
    for expected in (True, True, False):
        job_id, env, sid = claim(b, "fab_locator")
        assert env.query == "hello"
        assert b.fail_job(job_id, "fab_locator", "boom", sid) is expected
    assert b.get_job_result(job_id)["status"] == "dlq"
    assert b.redis.xlen(b.DLQ_PREFIX + "fab_locator") == 1


def creds(scopes, key="dev-hmac-key"):
    return request_mcp_credentials(SecureVaultBroker(backend="env"), "w1", "fab_locator", "t", "s", "tr",
                                   "fab-mcp-server", scopes, key)


def test_token_rules():
    assert creds(WORKER_SCOPE_POLICY["fab_locator"]).ttl_seconds == 300
    with pytest.raises(SVBAuthFailure):
        creds(["log:read:port_data"])
    with pytest.raises(SVBAuthFailure):
        creds(WORKER_SCOPE_POLICY["fab_locator"], key="wrong")


def test_every_specialist_may_use_its_own_scopes():
    from agents.specialists.worker import SPECIALISTS
    assert len(SPECIALISTS) == 11
    for name, cls in SPECIALISTS.items():
        assert cls.required_scopes and set(cls.required_scopes) <= set(WORKER_SCOPE_POLICY[name])


@pytest.fixture
def system():
    from agents.specialists.worker import SPECIALISTS, run_worker
    server = subprocess.Popen([sys.executable, "server.py"], cwd=os.path.join(ROOT, "mcp_servers"),
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    import socket
    for _ in range(80):
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", 8055)) == 0:
                break
        time.sleep(0.25)
    stop = threading.Event()
    threads = [threading.Thread(target=run_worker, args=(t, stop), daemon=True) for t in SPECIALISTS]
    [t.start() for t in threads]
    yield server
    stop.set()
    [t.join(3) for t in threads]
    server.terminate()
    server.wait()          # or the next test may talk to a server that is shutting down


def ask(query, **meta):
    from agents.edge.gia import GatewayInterfaceAgent, GIAUserPayload
    return GatewayInterfaceAgent().handle_request(GIAUserPayload(query=query, metadata=meta))


def test_full_run_uses_all_specialists(system):
    r = ask("Full viability report for high-purity quartz in Tamil Nadu")
    assert r.status == "success" and r.mode == "rules"
    assert len(r.agents) == 11 and all(a["status"] == "completed" for a in r.agents)
    assert sum(len(a["mcp_calls"]) for a in r.agents) == 26
    assert r.viability_score is None       # never invents a score without an LLM


def test_narrow_question_uses_fewer_specialists(system):
    r = ask("Which substrate gives better cooling?")
    assert [a["worker_type"] for a in r.agents] == ["thermal_materials_expert"]


def test_injected_fault_recovers_on_retry(system):
    r = ask("Copper foil import duty and shipping route", inject_fault="logistics_coordinator")
    hit = next(a for a in r.agents if a["worker_type"] == "logistics_coordinator")
    assert r.status == "success", [(a["worker_type"], a["status"], a["error_message"]) for a in r.agents]
    assert hit["status"] == "completed" and hit["retry_count"] == 1


def test_tool_server_down_gives_partial_not_a_crash(system):
    system.terminate(); system.wait()
    r = ask("Which substrate gives better cooling?")
    assert r.status == "partial" and r.degraded_mode
    assert r.agents[0]["status"] == "failed" and r.agents[0]["error_message"]
