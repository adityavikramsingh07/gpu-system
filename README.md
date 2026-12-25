# GPU Supply Chain Multi-Agent System

[![Tests](https://github.com/adityavikramsingh07/gpu-system/actions/workflows/tests.yml/badge.svg)](https://github.com/adityavikramsingh07/gpu-system/actions/workflows/tests.yml)

Ask a question about sourcing GPU materials in India. A LangGraph orchestrator plans it, sends the work
to up to 11 specialist agents through Redis queues, collects the results and writes one report.

**Live demo:** https://gpu-supply-chain-agents.onrender.com (free hosting, so the first load can take about a minute)

![Ten agents are done. The one that was made to fail is waiting for its second try.](docs/images/dashboard.png)

**Status: prototype.** The orchestration, queues, retries, permissions and tool calls are real.
The tools return **sample data**, so do not use the answers for real decisions.

## Run it

```bash
pip install -r requirements-demo.txt     # Python 3.11+, and Redis installed
python scripts/run_demo.py               # open http://localhost:8080
```

or with Docker: `docker build -t gpu-agents . && docker run -p 8080:8080 gpu-agents`

Set `GOOGLE_API_KEY` to let Gemini plan and write the report. Without a key it runs in **rules mode**:
agents are chosen by keyword, findings are joined by code, and no viability score is given.

## How it works

```
browser -> FastAPI -> LangGraph: planning -> fan_out -> await_results -> (healing) -> synthesis
                                              |              ^
                                              v              |
                                    11 Redis streams -> specialist workers -> MCP tool server (26 tools)
```

| Part | Where | What it does |
|---|---|---|
| Orchestrator | `orchestration/cog/` | Plans, dispatches, waits for results, writes the report |
| Queue | `core_services/dtb.py` | Redis Streams, retries with backoff, dead-letter queue |
| Workers | `agents/specialists/worker.py` | One loop per specialist, with heartbeats |
| Permissions | `core_services/svb.py` | Checks a signed request and the agent's allowed scopes, then issues a token that expires in 1 to 15 minutes |
| Tools | `mcp_servers/` | MCP server over SSE. Each agent calls its tools in parallel |
| Dashboard | `frontend/` | One page, no build step. Live agents, counters and events, all read from the API |

Tick "Make one agent fail first" on the dashboard to watch a job fail, go back to the queue and recover.

## Test it

```bash
redis-server &                       # tests use and clear Redis database 1
pip install pytest && pytest tests
```

Covers the job round trip, retry and dead letters, token rules, a full 11-agent run, recovery after a
failure, and a partial report when the tool server is down. On every push, GitHub also builds the Docker
image, starts it and asks it a question.

## Known limits

- Tool results are fixed sample text. Connecting real data sources is the next step.
- The tool server does not check the agents' tokens yet. Permissions are enforced when a token is issued.
- One shared system: no user accounts or separation between customers.
- `docker-compose.yml` (Kafka, Vault, Prometheus, Grafana) is optional and is not needed for the demo.
- The first plan of the system, including parts that were never built, is in [docs/original-design.md](docs/original-design.md).
