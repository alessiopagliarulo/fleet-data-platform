"""Tool-use loop on the Anthropic Messages API with a forced structured final answer."""

import json
import time

from fleet.agent.prompts import build_system
from fleet.agent.tools import Executor, Toolbox, execute
from fleet.config import get_settings
from fleet.contracts import AgentAnswer

MAX_TOOL_TURNS = 6
MAX_TOKENS = 2048

SUBMIT_TOOL = {
    "name": "submit_answer",
    "description": "Submit the final answer. Call exactly once, after any queries are done.",
    "input_schema": {
        "type": "object",
        "properties": {
            "answer": {"type": "string", "description": "One plain sentence with the number(s)."},
            "sql": {"type": "string", "description": "The T-SQL that produced the answer; empty if refused."},
            "metric_request": {"type": "object", "description": "The query_metric arguments, if used."},
        },
        "required": ["answer", "sql"],
    },
}


def _blocks_to_dicts(content) -> list[dict]:
    out = []
    for b in content:
        if b.type == "text":
            out.append({"type": "text", "text": b.text})
        elif b.type == "tool_use":
            out.append({"type": "tool_use", "id": b.id, "name": b.name, "input": b.input})
    return out


def answer(
    question: str, mode: str = "semantic", client=None, executor: Executor = execute, model: str | None = None
) -> AgentAnswer:
    """Answer one question. Never raises: failures are reported in AgentAnswer.error.

    `model` overrides settings.agent_model (the eval compares models).
    """
    settings = get_settings()
    model = model or settings.agent_model
    result = AgentAnswer(question=question, answer="", sql="", columns=[], rows=[], model=model)
    start = time.monotonic()
    usage = {"in": 0, "out": 0}
    try:
        if mode not in ("semantic", "baseline", "baseline_defs"):
            raise ValueError(f"unknown mode: {mode}")
        if client is None:
            if not settings.anthropic_api_key:
                raise RuntimeError("ANTHROPIC_API_KEY is not set")
            import anthropic

            client = anthropic.Anthropic(api_key=settings.anthropic_api_key)
        toolbox = Toolbox(mode, executor)
        submitted = _run_loop(client, model, question, mode, toolbox, usage)
        result.answer = str(submitted.get("answer", ""))
        if toolbox.last:
            last = toolbox.last
            result.sql, result.columns, result.rows, result.request = (
                last.sql,
                last.columns,
                last.rows,
                last.request,
            )
        elif submitted.get("sql"):
            result.sql = str(submitted["sql"])  # the model claimed SQL but nothing ran successfully
    except Exception as e:  # noqa: BLE001 - the caller (API, eval) must always get an AgentAnswer
        result.error = f"{type(e).__name__}: {e}"
    result.input_tokens, result.output_tokens = usage["in"], usage["out"]
    result.latency_ms = int((time.monotonic() - start) * 1000)
    return result


def _run_loop(client, model: str, question: str, mode: str, toolbox: Toolbox, usage: dict) -> dict:
    system = build_system(mode)
    tools = [*toolbox.specs(), SUBMIT_TOOL]
    messages: list[dict] = [{"role": "user", "content": question}]

    def call(tool_choice: dict):
        resp = client.messages.create(
            model=model, max_tokens=MAX_TOKENS, system=system, tools=tools,
            tool_choice=tool_choice, messages=messages,
        )  # fmt: skip
        usage["in"] += resp.usage.input_tokens
        usage["out"] += resp.usage.output_tokens
        messages.append({"role": "assistant", "content": _blocks_to_dicts(resp.content)})
        return [b for b in resp.content if b.type == "tool_use"]

    for _ in range(MAX_TOOL_TURNS):
        uses = call({"type": "auto"})
        submit = next((u for u in uses if u.name == "submit_answer"), None)
        others = [u for u in uses if u.name != "submit_answer"]
        if submit and not others:
            return dict(submit.input)
        if not uses:  # plain text reply: ask for the structured answer
            break
        results = [_tool_result(toolbox, u) for u in uses]
        messages.append({"role": "user", "content": results})
    # Out of turns or no tool call: force the structured answer.
    if messages[-1]["role"] == "assistant":
        messages.append({"role": "user", "content": "Call submit_answer now with your best answer."})
    uses = call({"type": "tool", "name": "submit_answer"})
    for u in uses:
        if u.name == "submit_answer":
            return dict(u.input)
    raise RuntimeError("model did not call submit_answer")


def _tool_result(toolbox: Toolbox, use) -> dict:
    if use.name == "submit_answer":  # submitted in the same turn as queries: answer was written blind
        out = {"error": "call submit_answer alone, after you have seen the query results"}
    else:
        out = toolbox.call(use.name, dict(use.input))
    block = {"type": "tool_result", "tool_use_id": use.id, "content": json.dumps(out, default=str)}
    if "error" in out:
        block["is_error"] = True
    return block
