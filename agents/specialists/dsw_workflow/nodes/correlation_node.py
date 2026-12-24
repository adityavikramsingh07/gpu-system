from agents.specialists.dsw_workflow.state import DSWWorkflowState
from agents.specialists.dsw_workflow.chains.correlation_chain import run_correlation_chain
from core.llm import llm_enabled

def correlation_node(state: DSWWorkflowState):
    if not llm_enabled():
        return {"correlation_result": ""}
    result = run_correlation_chain(state["system_prompt"], state["query"], state["analysis_result"])
    return {"correlation_result": result}
