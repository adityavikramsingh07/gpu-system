"""
scripts/run_demo.py
===================
Runs the whole demo on one machine or in one container:
Redis (if not already running), the MCP tool server, all workers, and the API with the dashboard.

    python scripts/run_demo.py            # then open http://localhost:8080
"""
import os
import shutil
import signal
import socket
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PORT = os.environ.get("PORT", "8080")
env = {**os.environ, "PYTHONPATH": ROOT, "PYTHONUNBUFFERED": "1"}
env.setdefault("DTB_BACKOFF_SCALE", "0.5")
procs = []


def is_open(host: str, port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex((host, port)) == 0


def wait_for(host: str, port: int, name: str) -> None:
    for _ in range(1200):      # free hosts have very little CPU, so allow 5 minutes
        if is_open(host, port):
            return
        time.sleep(0.25)
    sys.exit(f"{name} did not start on {host}:{port}")


def start(*cmd: str, cwd: str = ROOT) -> None:
    procs.append(subprocess.Popen(cmd, cwd=cwd, env=env))


def main() -> None:
    redis_host, redis_port = env.get("REDIS_HOST", "localhost"), int(env.get("REDIS_PORT", "6379"))
    if not is_open(redis_host, redis_port):
        if not shutil.which("redis-server"):
            sys.exit("Redis is not running. Install it (brew install redis / apt install redis) or set REDIS_HOST.")
        start("redis-server", "--port", str(redis_port), "--save", "", "--appendonly", "no", "--loglevel", "warning")
        wait_for(redis_host, redis_port, "Redis")

    py = sys.executable
    start(py, "server.py", cwd=os.path.join(ROOT, "mcp_servers"))
    wait_for("127.0.0.1", int(env.get("MCP_PORT", "8001")), "Tool server")
    start(py, "-m", "agents.specialists.worker", "--all")
    start(py, "-m", "uvicorn", "agents.edge.gia:create_gia_app", "--factory", "--host", "0.0.0.0", "--port", PORT)

    for s in (signal.SIGINT, signal.SIGTERM):
        signal.signal(s, lambda *_: sys.exit(0))
    try:
        while all(p.poll() is None for p in procs):   # if one part dies, stop all so the host restarts it
            time.sleep(1)
        sys.exit("A process stopped. Shutting down.")
    finally:
        for p in reversed(procs):
            p.terminate()


if __name__ == "__main__":
    main()
