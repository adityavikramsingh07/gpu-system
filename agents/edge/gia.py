"""
agents/edge/gia.py
===================
Gateway Interface Agent (GIA)

The GIA is the synchronous frontend edge node — the sole entry and exit point
for user interactions. It enforces input validation, payload canonicalization,
and final blueprint formatting before returning results.

Responsibilities:
  1. Receive raw user query (REST/gRPC/CLI)
  2. Validate and sanitize input (injection prevention, size limits)
  3. Extract structured context: region, materials, priority
  4. Format a GIARequest and invoke the COG graph
  5. Poll COG for completion (or stream events)
  6. Format and return the SynthesizedBlueprint as a structured response

The GIA is STATELESS — it holds no session data between calls.
All state flows through the COG via LangGraph checkpointing.

Design:
  - Synchronous HTTP interface (FastAPI)
  - Max payload: 4096 chars
  - Rate limiting: 10 req/min per user_id
  - Response timeout: 180s (configurable)
  - All validation failures return 400 with structured error
"""

from __future__ import annotations

import json
import os
import re
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncGenerator, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator, model_validator
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from core.llm import llm_enabled, mode
from core_services.event_log import client, read_events, recent_events
from orchestration.cog.state_schema import DSWWorkerType


# ============================================================================
# GIA REQUEST / RESPONSE MODELS
# ============================================================================

KNOWN_GPU_MATERIALS = [
    "high-purity quartz", "hpq", "silicon carbide", "sic",
    "copper foil", "copper", "gallium", "indium", "germanium",
    "hafnium oxide", "tungsten", "cobalt", "tantalum", "aluminum",
    "ultra-high-purity gases", "uhp gases", "photoresist chemicals",
    "cmp slurries", "etchants", "low-k dielectrics", "barrier metals",
]

KNOWN_REGIONS = [
    "southern india", "south india", "tamil nadu", "karnataka",
    "andhra pradesh", "telangana", "kerala", "india", "north india",
    "western india", "eastern india", "maharashtra", "gujarat",
]


class GIAUserPayload(BaseModel):
    """Raw payload received from the user."""
    query:     str  = Field(..., min_length=10, max_length=4096)
    user_id:   str  = Field(default="anonymous", max_length=64)
    priority:  int  = Field(default=5, ge=1, le=10)
    metadata:  Dict[str, Any] = Field(default_factory=dict)

    @field_validator("query")
    @classmethod
    def sanitize_query(cls, v: str) -> str:
        """Prevent prompt injection and strip dangerous patterns."""
        # Remove control characters
        v = re.sub(r"[\x00-\x1f\x7f]", " ", v).strip()
        # Detect obvious injection patterns
        injection_patterns = [
            r"ignore previous instructions",
            r"system prompt",
            r"<\|im_start\|>",
            r"<\|endoftext\|>",
        ]
        for pattern in injection_patterns:
            if re.search(pattern, v, re.IGNORECASE):
                raise ValueError(f"Query contains disallowed pattern: {pattern}")
        return v

    @field_validator("user_id")
    @classmethod
    def validate_user_id(cls, v: str) -> str:
        """Alphanumeric + dashes only."""
        if not re.match(r"^[a-zA-Z0-9_\-]+$", v):
            return "anonymous"
        return v


class GIAResponse(BaseModel):
    """Structured response returned to the user."""
    request_id:           str
    session_id:           str
    status:               str             # success | partial | failed
    blueprint:            Optional[Dict[str, Any]] = None
    viability_score:      Optional[float]          = None
    confidence_overall:   Optional[float]          = None
    degraded_mode:        bool             = False
    processing_time_ms:   float            = 0.0
    warnings:             List[str]        = Field(default_factory=list)
    mode:                 str              = "rules"   # "llm" or "rules" (no API key set)
    plan_reasoning:       str              = ""
    agents:               List[Dict[str, Any]] = Field(default_factory=list)
    error:                Optional[str]    = None
    generated_at:         str              = Field(default_factory=lambda: datetime.utcnow().isoformat())


# ============================================================================
# GATEWAY INTERFACE AGENT
# ============================================================================

class GatewayInterfaceAgent:
    """
    GIA: Synchronous frontend edge node.

    Wraps the entire COG invocation in a clean request/response contract.
    All errors are caught here and returned as structured GIAResponse objects
    — the COG never surfaces raw exceptions to users.
    """

    def __init__(
        self,
        cog_timeout_seconds: int = 180,
        max_query_length:    int = 4096,
    ):
        self.cog_timeout_s    = cog_timeout_seconds
        self.max_query_length = max_query_length

    def handle_request(self, payload: GIAUserPayload) -> GIAResponse:
        """
        Main entry point for user requests.

        Flow:
          1. Validate payload
          2. Extract context (materials, region)
          3. Build GIARequest
          4. Invoke COG
          5. Format and return response

        Args:
            payload: Validated GIAUserPayload

        Returns:
            GIAResponse with blueprint or error
        """
        from orchestration.cog.state_schema import GIARequest
        from orchestration.cog.graph import invoke_cog
        from utils.telemetry import get_tracer

        tracer     = get_tracer()
        request_id = f"req-{uuid.uuid4().hex[:12]}"
        trace_id   = str(uuid.uuid4())
        t_start    = time.perf_counter()

        with tracer.start_as_current_span("gia.handle_request") as span:
            span.set_attribute("request_id", request_id)
            span.set_attribute("user_id",    payload.user_id)
            span.set_attribute("trace_id",   trace_id)
            span.set_attribute("query_len",  len(payload.query))

            try:
                # ── Extract context ──────────────────────────────────────────
                materials = self._extract_materials(payload.query)
                region    = self._extract_region(payload.query)

                span.set_attribute("materials_found", len(materials))
                span.set_attribute("region",           region)

                # ── Build GIARequest ─────────────────────────────────────────
                gia_request = GIARequest(
                    request_id     = request_id,
                    raw_query      = payload.query,
                    user_id        = payload.user_id,
                    region_context = region,
                    materials      = materials,
                    priority       = payload.priority,
                    metadata       = payload.metadata,
                )

                # ── Invoke COG ───────────────────────────────────────────────
                final_state = invoke_cog(
                    gia_request = gia_request,
                    trace_id    = trace_id,
                )

                elapsed_ms = (time.perf_counter() - t_start) * 1000

                # ── Extract results ──────────────────────────────────────────
                blueprint = final_state.get("synthesized_blueprint")
                warnings  = final_state.get("warnings", [])
                fatal_err = final_state.get("fatal_error")

                if fatal_err:
                    return GIAResponse(
                        request_id         = request_id,
                        session_id         = gia_request.session_id,
                        status             = "failed",
                        error              = fatal_err,
                        processing_time_ms = elapsed_ms,
                        warnings           = warnings,
                    )

                if blueprint is None:
                    return GIAResponse(
                        request_id         = request_id,
                        session_id         = gia_request.session_id,
                        status             = "failed",
                        error              = "COG produced no blueprint",
                        processing_time_ms = elapsed_ms,
                    )

                return GIAResponse(
                    request_id           = request_id,
                    session_id           = gia_request.session_id,
                    status               = "partial" if blueprint.degraded_mode else "success",
                    blueprint            = blueprint.model_dump(mode="json"),
                    viability_score      = blueprint.viability_score if llm_enabled() else None,
                    mode                 = mode(),
                    plan_reasoning       = final_state.get("planner_reasoning", ""),
                    agents               = [r.model_dump(mode="json") for r in final_state.get("dsw_results", [])],
                    confidence_overall   = blueprint.confidence_overall,
                    degraded_mode        = blueprint.degraded_mode,
                    processing_time_ms   = elapsed_ms,
                    warnings             = warnings,
                )

            except Exception as e:
                elapsed_ms = (time.perf_counter() - t_start) * 1000
                span.set_attribute("error", str(e))
                return GIAResponse(
                    request_id         = request_id,
                    session_id         = "",
                    status             = "failed",
                    error              = f"GIA internal error: {e}",
                    processing_time_ms = elapsed_ms,
                )

    def _extract_materials(self, query: str) -> List[str]:
        """Extract GPU supply chain material names from user query."""
        query_lower = query.lower()
        found = []
        for material in KNOWN_GPU_MATERIALS:
            if material in query_lower:
                found.append(material.title())
        # Deduplicate (HPQ and High-Purity Quartz both match → use longer form)
        if "Hpq" in found and "High-Purity Quartz" in found:
            found.remove("Hpq")
        return found or ["Unspecified Material"]

    def _extract_region(self, query: str) -> str:
        """Extract geographic region from user query."""
        query_lower = query.lower()
        for region in KNOWN_REGIONS:
            if region in query_lower:
                return region.title()
        return "India"


# ============================================================================
# FASTAPI APPLICATION
# ============================================================================

def create_gia_app() -> FastAPI:
    """
    Create and return the GIA FastAPI application.

    Routes:
      POST /v1/supply-chain/analyze  → run a question through the agents
      GET  /v1/health                → checks Redis and counts live workers
      GET  /v1/metrics               → real counters
      GET  /v1/agents                → which specialists are online
      GET  /v1/events                → live event feed (SSE)
      GET  /                         → dashboard
    """
    app = FastAPI(
        title       = "GPU Supply Chain GIA",
        description = "Gateway Interface Agent — India GPU Manufacturing Supply Chain MAS",
        version     = "1.0.0",
    )

    # ── CORS: allow the frontend (port 5500) to call us ─────────────────────
    app.add_middleware(
        CORSMiddleware,
        allow_origins     = ["*"],
        allow_credentials = False,
        allow_methods     = ["*"],
        allow_headers     = ["*"],
    )

    gia = GatewayInterfaceAgent()
    limit = int(os.environ.get("RATE_LIMIT_PER_MIN", "10"))

    def check_rate(ip: str) -> None:
        key = f"rate:{ip}:{int(time.time() // 60)}"
        used = client().incr(key)
        client().expire(key, 120)
        if used > limit:
            raise HTTPException(429, f"Limit is {limit} questions a minute. Please wait.")

    # ────────────────────────────────────────────────────────────────────────
    @app.post("/v1/supply-chain/analyze", response_model=GIAResponse)
    async def analyze(payload: GIAUserPayload, request: Request):
        """Submit a supply chain viability analysis request."""
        # Behind a host's proxy the visitor's address is in X-Forwarded-For
        forwarded = request.headers.get("x-forwarded-for", "").split(",")[0].strip()
        check_rate(forwarded or (request.client.host if request.client else "unknown"))
        client().incr("metrics:requests")
        response = await run_in_threadpool(gia.handle_request, payload)
        status_code = 200 if response.status != "failed" else 500
        return JSONResponse(content=response.model_dump(), status_code=status_code)

    # ────────────────────────────────────────────────────────────────────────
    def online_workers() -> List[str]:
        return [w.value for w in DSWWorkerType if client().exists(f"heartbeat:{w.value}")]

    @app.get("/v1/health")
    def health():
        try:
            client().ping()
            workers = len(online_workers())
        except Exception as e:
            return JSONResponse({"status": "down", "redis": str(e)}, status_code=503)
        ok = workers == len(DSWWorkerType)
        return {"status": "healthy" if ok else "degraded", "workers_online": workers,
                "workers_total": len(DSWWorkerType), "mode": mode()}

    # ────────────────────────────────────────────────────────────────────────
    @app.get("/v1/metrics")
    def metrics():
        r = client()
        names = ("requests", "jobs_completed", "retries", "dead_letters")
        return {n: int(r.get(f"metrics:{n}") or 0) for n in names} | {"workers_online": len(online_workers())}

    # ────────────────────────────────────────────────────────────────────────
    @app.get("/v1/agents")
    def agents():
        live = set(online_workers())
        return [{"id": w.value, "online": w.value in live} for w in DSWWorkerType]

    # ────────────────────────────────────────────────────────────────────────
    @app.get("/v1/events")
    async def events(request: Request):
        """Server-Sent Events: the last 20 real events, then new ones as they happen."""
        async def stream() -> AsyncGenerator[str, None]:
            batch = await run_in_threadpool(recent_events, 20)
            last = batch[-1][0] if batch else "0"
            while not await request.is_disconnected():
                for event_id, fields in batch:
                    last = event_id
                    yield f"id: {event_id}\ndata: {json.dumps(fields)}\n\n"
                if not batch:
                    yield ": keep-alive\n\n"
                batch = await run_in_threadpool(read_events, last, 3000)

        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    # ────────────────────────────────────────────────────────────────────────
    frontend = Path(__file__).resolve().parents[2] / "frontend"
    app.mount("/", StaticFiles(directory=frontend, html=True), name="frontend")

    return app
