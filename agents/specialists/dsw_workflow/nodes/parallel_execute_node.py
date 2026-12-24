import asyncio
import os
from agents.specialists.dsw_workflow.state import DSWWorkflowState
from agents.specialists.dsw_workflow.tools.mcp_client import execute_tools_parallel

def parallel_execute_node(state: DSWWorkflowState):
    token = state.get("_ephemeral_token")
    url = os.environ.get("MCP_URL", "http://localhost:8001/sse")
    params = {
        "region": state["region_focus"],
        "material": state["material_focus"],
        "query": state["query"]
    }
    
    results, mcp_calls = asyncio.run(execute_tools_parallel(
        url, token, state["required_tools"], params, state["mcp_server_id"]
    ))
    
    if mcp_calls and not any(c.success for c in mcp_calls):
        raise RuntimeError("all tool calls failed: " + "; ".join(str(c.error_detail) for c in mcp_calls)[:300])
    if not mcp_calls and state["required_tools"]:
        raise RuntimeError(str(next(iter(results.values()), "tool server unreachable"))[:300])

    return {"tool_results": results, "mcp_calls": mcp_calls}
