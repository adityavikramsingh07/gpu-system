"""
orchestration/cog/rules.py
==========================
Planning and synthesis without an LLM. Used when no API key is set, so the pipeline can still be
run and tested end to end. It picks specialists by keyword and joins their findings.
It does not score viability: that needs judgement, so the report says "not scored".
"""
from __future__ import annotations

from typing import Any, Dict, List

KEYWORDS = {
    "geological_expert":        ["quartz", "hpq", "deposit", "mineral", "mining", "ore", "gallium", "silicon"],
    "mining_lease_analyst":     ["lease", "legal", "land", "mining", "deposit"],
    "chemical_infra_analyst":   ["chemical", "purity", "refin", "process", "gas", "etch", "quartz", "hpq"],
    "semiconductor_grade_qa":   ["grade", "purity", "semi", "certif", "quality", "quartz", "hpq"],
    "logistics_coordinator":    ["logistic", "port", "transport", "ship", "route", "warehouse", "copper", "sourc"],
    "trade_policy_expert":      ["trade", "tariff", "pli", "import", "export", "policy", "duty", "copper"],
    "fab_locator":              ["fab", "osat", "site", "plant", "park", "location"],
    "environmental_compliance": ["environment", "clearance", "pollution", "green", "fab", "mining"],
    "workforce_analyst":        ["workforce", "talent", "labour", "labor", "engineer", "skill", "fab"],
    "thermal_materials_expert": ["thermal", "tim", "substrate", "heat", "cooling"],
    "supply_chain_forecaster":  ["forecast", "demand", "risk", "viab", "supply", "sourc"],
}
BROAD = ("viability", "full report", "end to end", "end-to-end", "overall", "complete")


def plan(query: str, region: str, materials: List[str], available: List[str]) -> Dict[str, Any]:
    q = query.lower()
    if any(b in q for b in BROAD):
        chosen, why = list(available), "broad question, so all specialists run"
    else:
        chosen = [w for w in available if any(k in q for k in KEYWORDS.get(w, []))]
        why = "matched by keywords in the question"
        if not chosen:
            chosen, why = list(available), "no keyword matched, so all specialists run"
    return {
        "reasoning": f"Rules mode: {why}.",
        "steps": [
            {"step_index": i, "worker_type": w, "query": query, "region_focus": region,
             "material_focus": ", ".join(materials), "priority": 3}
            for i, w in enumerate(chosen)
        ],
    }


def synthesise(ctx: Dict[str, Any]) -> Dict[str, Any]:
    done, failed = ctx["completed_data"] + ctx["partial_data"], ctx["failed_workers"]
    lines = [f"{r['worker'].replace('_', ' ').capitalize()}: {r['summary']}" for r in done]
    return {
        "title": f"{', '.join(ctx['materials'])} in {ctx['region']}",
        "executive_summary": "\n".join(lines) or "No specialist returned a result.",
        "viability_score": 0.0,
        "recommendations": [],
        "data_gaps": [r["worker"] for r in failed],
    }
