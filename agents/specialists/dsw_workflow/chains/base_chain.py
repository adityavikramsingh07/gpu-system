from langchain_core.messages import SystemMessage, HumanMessage

from core.llm import get_llm


def invoke_gemini(system_prompt: str, user_prompt: str) -> str:
    llm = get_llm(temperature=0)
    res = llm.invoke([SystemMessage(content=system_prompt), HumanMessage(content=user_prompt)])
    return res.content
