from agents.specialists.dsw_workflow.state import DSWWorkflowState
from agents.specialists.dsw_workflow.chains.report_chain import run_report_chain
from core.llm import llm_enabled

def report_node(state: DSWWorkflowState):
    if not llm_enabled():
        # Rules mode: report exactly what the tools returned. Confidence is the share of tools that answered.
        results = state["tool_results"]
        ok = {k: v for k, v in results.items() if not str(v).startswith("ERROR")}
        return {
            "final_summary": "; ".join(str(v) for v in ok.values()),
            "final_data": dict(results),
            "confidence": round(len(ok) / max(len(results), 1), 2),
            "status": "completed" if len(ok) == len(results) else "partial",
        }

    parsed = run_report_chain(
        state["system_prompt"], 
        state["analysis_result"], 
        state["correlation_result"], 
        state["recommendation_result"]
    )
    return {
        "final_summary": parsed.get("summary", ""),
        "final_data": parsed.get("data", {}),
        "confidence": parsed.get("confidence", 0.0),
        "status": "completed"
    }
