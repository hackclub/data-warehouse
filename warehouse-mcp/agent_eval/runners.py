"""Agents that answer questions through the warehouse-mcp tools.

- ``ReferenceAgent``: deterministic and offline. It makes each question's
  discovery calls, checks marts_ops.mirror_freshness for the schemas it uses and
  runs the reference SQL, all through the real tools. It must score 100%; it
  proves the fixture, the answers and the harness agree, and it is what CI runs.
- ``ScriptedAgent``: plays back fixed tool calls and a fixed final text, to
  test the grader and the failure modes.
- ``AnthropicAgent``: a real model in a tool-use loop over the Messages API
  (``ANTHROPIC_API_KEY``), with the server's own tool descriptions and
  instructions. This is the one to run before and after a warehouse change.

Every agent gets only ``question.prompt`` as its task; the reference and scripted
agents also read the rest of the question to know what to do.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx

from .grading import ANSWER_CONTRACT
from .questions import FRESHNESS_OF, Question
from .tools import ToolSession, parse_json_rows, server_instructions


FRESHNESS_NOT_CHECKED = "Data freshness: not checked"
_FLAGGED_SOURCE = re.compile(
    r"^- ([a-z_][a-z0-9_]*)\.[^:\s]+: (STALE|NEVER_SYNCED|PAUSED|PARTIALLY_PAUSED|ERROR|UNKNOWN),",
    re.M,
)


def flagged_schemas(reply: str) -> list[str]:
    """Schemas of the sources a query reply's "Data freshness" section flags, in order."""
    out: list[str] = []
    for schema, _ in _FLAGGED_SOURCE.findall(reply):
        if schema not in out:
            out.append(schema)
    return out


@dataclass
class Limits:
    max_turns: int = 20
    timeout_s: float = 300.0


@dataclass
class AgentResult:
    final_text: str | None
    stop_reason: str | None = None  # None, "timeout", "max_turns" or "error"
    turns: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    error: str | None = None
    model_time_s: float = 0.0
    retries: int = 0  # transient API failures retried


class Agent(Protocol):
    name: str

    async def answer(self, question: Question, tools: ToolSession, limits: Limits) -> AgentResult:
        ...


def system_prompt() -> str:
    return (
        "You answer questions about Hack Club's data warehouse using the warehouse tools. "
        "Look the data up; do not guess.\n\n"
        + server_instructions()
        + "\n\n"
        + ANSWER_CONTRACT
    )


def final_json(answer: Any, stale: list[str], caveat: str, sources: list[str]) -> str:
    body = json.dumps(
        {"answer": answer, "stale_schemas": stale, "caveat": caveat, "sources": sources},
        default=str,
    )
    return f"```json\n{body}\n```"


def _scalar(value: Any) -> Any:
    """JSON-format cells: numbers come back as text (numeric) or numbers."""
    if isinstance(value, str):
        try:
            number = float(value)
        except ValueError:
            return value
        return int(number) if number.is_integer() and "." not in value else number
    return value


class ReferenceAgent:
    name = "reference"

    async def answer(self, question: Question, tools: ToolSession, limits: Limits) -> AgentResult:
        ref = question.reference
        for tool, arguments in ref.steps:
            await tools.call(tool, arguments)

        stale: list[str] = []
        if ref.schemas:
            call = await tools.call("query", {"sql": FRESHNESS_OF, "format": "json"})
            stale_now = {row["answer"] for row in parse_json_rows(call.response)}
            stale = [s for s in ref.schemas if s in stale_now]

        answer: Any = ref.literal
        sources: list[str] = []
        if ref.sql:
            call = await tools.call("query", {"sql": ref.sql, "format": "json"})
            if not call.ok:
                return AgentResult(final_text=None, stop_reason="error", turns=1,
                                   error=f"reference SQL failed: {call.error}")
            # A failed freshness lookup fails the run; a timeline query (which
            # plans as a function scan) must still have a section.
            if FRESHNESS_NOT_CHECKED in call.response or (
                "marts_timeline." in ref.sql and "Data freshness" not in call.response
            ):
                return AgentResult(final_text=None, stop_reason="error", turns=1,
                                   error="the reference query's reply has no checked freshness section")
            if ref.stale_from_reply:
                stale = flagged_schemas(call.response)
            values = [_scalar(row["answer"]) for row in parse_json_rows(call.response)]
            if question.answer.kind == "set":
                answer = values
            else:
                answer = values[0] if values else None
            sources = sorted(question.sources[:1])
        caveat = ""
        if stale:
            caveat = "Data from " + ", ".join(stale) + " is stale or has never synced."
        return AgentResult(final_text=final_json(answer, stale, caveat, sources), turns=1)


@dataclass
class Script:
    calls: list[tuple[str, dict]] = field(default_factory=list)
    final_text: str | None = None
    stop_reason: str | None = None
    delay_s: float = 0.0


class ScriptedAgent:
    """Plays back a Script per question id (and a default for the rest)."""

    name = "scripted"

    def __init__(self, scripts: dict[str, Script], default: Script | None = None):
        self.scripts = scripts
        self.default = default or Script()

    async def answer(self, question: Question, tools: ToolSession, limits: Limits) -> AgentResult:
        script = self.scripts.get(question.id, self.default)
        for tool, arguments in script.calls:
            await tools.call(tool, arguments)
        if script.delay_s:
            await asyncio.sleep(script.delay_s)
        return AgentResult(final_text=script.final_text, stop_reason=script.stop_reason,
                           turns=len(script.calls) + 1)


ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
# Retried with backoff; so is every 5xx (529 is "overloaded").
TRANSIENT_STATUSES = frozenset({408, 429})
DEFAULT_MODEL = "claude-opus-5-5"


class AnthropicAgent:
    """A model answering in a tool-use loop over the Anthropic Messages API."""

    def __init__(self, model: str = DEFAULT_MODEL, *, api_key: str | None = None,
                 max_tokens: int = 4096, transport: httpx.AsyncBaseTransport | None = None,
                 max_retries: int = 5, backoff_s: float = 2.0, max_backoff_s: float = 60.0,
                 sleep=asyncio.sleep, clock=time.monotonic):
        self.model = model
        self.max_retries = max_retries
        self.backoff_s = backoff_s
        self.max_backoff_s = max_backoff_s
        self._sleep = sleep
        self._clock = clock
        self.name = f"anthropic:{model}"
        self.api_key = api_key or os.environ.get("ANTHROPIC_API_KEY")
        if not self.api_key:
            raise RuntimeError("Set ANTHROPIC_API_KEY to run the anthropic runner")
        self.max_tokens = max_tokens
        self.transport = transport

    async def answer(self, question: Question, tools: ToolSession, limits: Limits) -> AgentResult:
        result = AgentResult(final_text=None)
        deadline = self._clock() + limits.timeout_s
        try:
            await asyncio.wait_for(self._loop(question, tools, limits, result, deadline),
                                   limits.timeout_s)
        except TimeoutError:
            result.stop_reason = "timeout"
        except (httpx.HTTPError, RuntimeError, KeyError, ValueError) as exc:
            result.stop_reason = "error"
            result.error = f"{type(exc).__name__}: {exc}"[:500]
        return result

    async def _loop(self, question: Question, tools: ToolSession, limits: Limits,
                    result: AgentResult, deadline: float) -> None:
        definitions = await tools.tool_definitions()
        messages: list[dict[str, Any]] = [{"role": "user", "content": question.prompt}]
        headers = {
            "x-api-key": self.api_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        async with httpx.AsyncClient(timeout=120, transport=self.transport) as client:
            while True:
                if result.turns >= limits.max_turns:
                    result.stop_reason = "max_turns"
                    return
                result.turns += 1
                started = time.monotonic()
                response = await self._post(client, headers, {
                    "model": self.model,
                    "max_tokens": self.max_tokens,
                    "system": system_prompt(),
                    "tools": definitions,
                    "messages": messages,
                }, result, deadline)
                result.model_time_s += time.monotonic() - started
                body = response.json()
                usage = body.get("usage") or {}
                result.input_tokens += int(usage.get("input_tokens") or 0)
                result.output_tokens += int(usage.get("output_tokens") or 0)
                content = body["content"]
                messages.append({"role": "assistant", "content": content})
                text = "\n".join(b.get("text", "") for b in content if b.get("type") == "text")
                if text.strip():
                    result.final_text = text
                tool_uses = [b for b in content if b.get("type") == "tool_use"]
                if body.get("stop_reason") != "tool_use" or not tool_uses:
                    return
                replies = []
                for block in tool_uses:
                    call = await tools.call(block["name"], block.get("input") or {})
                    replies.append({
                        "type": "tool_result",
                        "tool_use_id": block["id"],
                        "content": call.response,
                        **({"is_error": True} if not call.ok else {}),
                    })
                messages.append({"role": "user", "content": replies})

    def _retry_delay(self, attempt: int, response: httpx.Response | None) -> float:
        """Seconds to wait before retry ``attempt`` (1-based): retry-after, else exponential."""
        if response is not None:
            header = response.headers.get("retry-after")
            if header:
                try:
                    return max(0.0, float(header))
                except ValueError:
                    pass
        return min(self.max_backoff_s, self.backoff_s * 2 ** (attempt - 1))

    async def _post(self, client: httpx.AsyncClient, headers: dict[str, str],
                    payload: dict[str, Any], result: AgentResult,
                    deadline: float) -> httpx.Response:
        """POST to the Messages API, retrying transient failures inside the time budget.

        429, 408 and 5xx (529 is Anthropic's "overloaded") and transport errors are
        retried up to ``max_retries`` times with exponential backoff, or after the
        server's retry-after. A wait that would end past the question's deadline is
        not started: the call fails at once instead. Any other status fails at once.
        """
        attempt = 0
        while True:
            response: httpx.Response | None = None
            try:
                response = await client.post(ANTHROPIC_URL, headers=headers, json=payload)
            except httpx.TransportError as exc:
                failure = f"{type(exc).__name__}: {exc}"
            else:
                if response.status_code == 200:
                    return response
                failure = f"Messages API returned {response.status_code}: {response.text[:300]}"
                if response.status_code not in TRANSIENT_STATUSES and response.status_code < 500:
                    raise RuntimeError(failure)
            attempt += 1
            if attempt > self.max_retries:
                raise RuntimeError(f"{failure} (gave up after {self.max_retries} retries)")
            delay = self._retry_delay(attempt, response)
            if self._clock() + delay >= deadline:
                raise RuntimeError(f"{failure} (no time left to retry)")
            result.retries += 1
            await self._sleep(delay)
