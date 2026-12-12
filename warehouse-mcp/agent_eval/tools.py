"""The warehouse-mcp tools, called in process and recorded.

``ToolSession`` opens warehouse-mcp's own Database pool on a URL (the fixture's
read-only login), then runs each call through ``server.call_tool``: the same
code path, descriptions, limits and error messages an agent gets over HTTP.
Every call is recorded with its arguments, duration and outcome. The outcome
is the one the server writes to its audit log (``ok``, ``validation_error``,
``timeout``...), captured by wrapping the server's audit hook.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

MCP_DIR = Path(__file__).resolve().parents[1]
if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

import db as warehouse_db  # noqa: E402
import server as mcp_server  # noqa: E402


@dataclass
class ToolCall:
    tool: str
    arguments: dict[str, Any]
    outcome: str
    duration_s: float
    response_chars: int
    error: str | None = None
    response: str = ""

    @property
    def ok(self) -> bool:
        return self.outcome == "ok"

    def key(self) -> str:
        """Identical calls share a key (used to count redundant calls)."""
        return self.tool + ":" + json.dumps(self.arguments, sort_keys=True, default=str)

    def to_dict(self, *, include_response: bool = True) -> dict[str, Any]:
        out = asdict(self)
        if not include_response:
            out.pop("response")
        return out


@dataclass
class ToolSession:
    """Calls warehouse-mcp's tools against one database and records each call."""

    calls: list[ToolCall] = field(default_factory=list)
    _outcomes: list[dict[str, Any]] = field(default_factory=list)
    _original_audit: Any = None
    _original_url: str | None = None

    async def open(self, database_url: str) -> None:
        # warehouse-mcp's Database reads its URL from the environment; close()
        # puts the caller's value back.
        self._original_url = os.environ.get("WAREHOUSE_COOLIFY_URL")
        os.environ["WAREHOUSE_COOLIFY_URL"] = database_url
        await warehouse_db.init_database()
        self._original_audit = mcp_server._emit_audit_log

        async def record_outcome(**kwargs):
            if kwargs.get("event", "mcp_tool_call") == "mcp_tool_call":
                self._outcomes.append(
                    {"outcome": kwargs.get("outcome"), "error": kwargs.get("error")}
                )
            await self._original_audit(**kwargs)

        mcp_server._emit_audit_log = record_outcome

    async def close(self) -> None:
        if self._original_audit is not None:
            mcp_server._emit_audit_log = self._original_audit
            self._original_audit = None
        await warehouse_db.close_database()
        if self._original_url is None:
            os.environ.pop("WAREHOUSE_COOLIFY_URL", None)
        else:
            os.environ["WAREHOUSE_COOLIFY_URL"] = self._original_url
        self._original_url = None

    def reset(self) -> list[ToolCall]:
        """Start a new question: return and forget the calls so far."""
        calls, self.calls = self.calls, []
        return calls

    async def tool_definitions(self) -> list[dict[str, Any]]:
        tools = await mcp_server.list_tools()
        return [
            {"name": t.name, "description": t.description, "input_schema": t.inputSchema}
            for t in tools
        ]

    async def call(self, tool: str, arguments: dict[str, Any]) -> ToolCall:
        before = len(self._outcomes)
        started = time.monotonic()
        try:
            contents = await mcp_server.call_tool(tool, dict(arguments or {}))
            text = "\n".join(getattr(c, "text", "") for c in contents)
            recorded = self._outcomes[before] if len(self._outcomes) > before else {}
            outcome = recorded.get("outcome") or "ok"
            error = recorded.get("error")
        except Exception as exc:  # the server's own handler catches nearly everything
            text = f"Tool call failed: {type(exc).__name__}"
            outcome, error = "harness_error", type(exc).__name__
        call = ToolCall(
            tool=tool,
            arguments=dict(arguments or {}),
            outcome=outcome,
            duration_s=round(time.monotonic() - started, 4),
            response_chars=len(text),
            error=error,
            response=text,
        )
        self.calls.append(call)
        return call


async def tool_descriptions_hash() -> str:
    """A short hash of every tool's name, description and schema.

    A before/after comparison shows whether the tools the agent saw changed.
    """
    tools = await mcp_server.list_tools()
    blob = json.dumps(
        [[t.name, t.description, t.inputSchema] for t in tools], sort_keys=True
    ) + (mcp_server.mcp.instructions or "")
    return hashlib.sha256(blob.encode()).hexdigest()[:12]


def server_instructions() -> str:
    return mcp_server.mcp.instructions or ""


def parse_json_rows(text: str) -> list[dict[str, Any]]:
    """Rows from a query/get_rows reply made with format='json'."""
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows
