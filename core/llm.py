"""
core/llm.py
===========
One place that decides whether an LLM is available.

With GOOGLE_API_KEY (or GEMINI_API_KEY) set, agents use Gemini.
Without a key the system runs in "rules" mode: planning, routing, queueing, tool calls,
retries and aggregation are all real, but text is assembled by code, not written by an LLM.
Every response says which mode produced it.
"""
import os


def llm_enabled() -> bool:
    return bool(os.environ.get("GOOGLE_API_KEY") or os.environ.get("GEMINI_API_KEY"))


def mode() -> str:
    return "llm" if llm_enabled() else "rules"


def get_llm(**kwargs):
    from langchain_google_genai import ChatGoogleGenerativeAI

    key = os.environ.get("GOOGLE_API_KEY") or os.environ.get("GEMINI_API_KEY")
    return ChatGoogleGenerativeAI(
        model=os.environ.get("GEMINI_MODEL", "gemini-2.0-flash"),
        google_api_key=key,
        **kwargs,
    )
