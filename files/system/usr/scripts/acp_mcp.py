#!/usr/bin/env python3
"""Single-file MCP stdio server that bridges to ACP agents (e.g., opencode acp).

Zero third-party dependencies; requires Python 3.10+.
"""

from __future__ import annotations

import argparse
import asyncio
import contextvars
import json
import math
import os
import secrets
import shlex
import stat
import sys
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Constants & JSON-RPC 2.0 helpers
# ---------------------------------------------------------------------------

JSONRPC_VERSION = "2.0"

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603

ACP_PROTOCOL_VERSION = 1
SUBPROCESS_STREAM_LIMIT = 16 * 1024 * 1024  # 16 MiB
SUPPORTED_MCP_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
DEFAULT_MCP_VERSION = "2025-11-25"
SERVER_NAME = "acp-mcp"
SERVER_VERSION = "0.1.0"

# MCP Tasks (2025-11-25 / SEP-1686) defaults and bounds.
MCP_TASKS_VERSION = "2025-11-25"
DEFAULT_TASK_TTL_MS = 300_000
MAX_TASK_TTL_MS = 3_600_000
DEFAULT_TASK_POLL_INTERVAL_MS = 500
MAX_ACTIVE_TASKS = 100
MAX_STORED_TASKS = 500
TASK_LIST_PAGE_SIZE = 50
MAX_CURSOR_DIGITS = 18
RELATED_TASK_META_KEY = "io.modelcontextprotocol/related-task"

_CURRENT_TASK_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "_CURRENT_TASK_ID", default=None
)

# RFC 5424 severity ordering used by MCP `logging/setLevel`.
LOG_LEVEL_ORDER: dict[str, int] = {
    "debug": 10,
    "info": 20,
    "notice": 25,
    "warning": 30,
    "error": 40,
    "critical": 50,
    "alert": 60,
    "emergency": 70,
}

PermissionNotifier = Callable[[dict[str, Any]], Awaitable[None]]
PermissionHandler = Callable[..., Awaitable[dict[str, Any]]]
DisconnectHandler = Callable[[str, int], None]
TaskStatusNotifier = Callable[[dict[str, Any]], Awaitable[None]]
TaskStateCallback = Callable[[str, str, str], Awaitable[None]]


def _is_strict_int(value: Any) -> bool:
    """Return True for `int` values excluding `bool`."""
    return isinstance(value, int) and not isinstance(value, bool)


def _is_valid_rpc_id(value: Any) -> bool:
    """Return True for valid JSON-RPC 2.0 request IDs (string or non-bool int)."""
    return isinstance(value, str) or _is_strict_int(value)


def _reject_json_constant(token: str) -> Any:
    """Reject non-standard JSON constants (`NaN`, `Infinity`, `-Infinity`)."""
    raise ValueError(f"Invalid JSON constant: {token}")


def _validate_positive_finite(
    value: Any,
    field_name: str,
    error_factory: Callable[[str], Exception],
) -> float:
    """Validate that `value` is a finite positive real number (excluding `bool`)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise error_factory(f"{field_name} must be a positive finite number, got {value!r}")
    try:
        num = float(value)
    except OverflowError as exc:
        raise error_factory(f"{field_name} must be a positive finite number, got {value!r}") from exc
    if not math.isfinite(num) or num <= 0:
        raise error_factory(f"{field_name} must be a positive finite number, got {value!r}")
    return num


def _validate_nonempty_prompt_blocks(
    prompt_text: str | None,
    content_blocks: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Build and validate ACP prompt content blocks before creating/mutating any session."""
    blocks: list[dict[str, Any]] = []
    if prompt_text:
        blocks.append({"type": "text", "text": prompt_text})
    if content_blocks:
        for idx, block in enumerate(content_blocks):
            if not isinstance(block, dict):
                raise AcpError(f"content_blocks[{idx}] must be an object")
            block_type = block.get("type")
            if not isinstance(block_type, str) or not block_type:
                raise AcpError(f"content_blocks[{idx}] requires a non-empty string 'type'")
            blocks.append(block)
    if not blocks:
        raise AcpError("Prompt must include non-empty 'prompt' text or 'content_blocks'")
    return blocks


@dataclass
class JsonRpcError(Exception):
    """Local MCP JSON-RPC 2.0 protocol error (never raised for remote ACP agent errors)."""

    code: int
    message: str
    data: Any = None

    def __str__(self) -> str:
        if self.data is not None:
            return f"JSON-RPC error {self.code}: {self.message} ({self.data})"
        return f"JSON-RPC error {self.code}: {self.message}"

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"code": self.code, "message": self.message}
        if self.data is not None:
            payload["data"] = self.data
        return payload


def make_request(req_id: int | str, method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    msg: dict[str, Any] = {"jsonrpc": JSONRPC_VERSION, "id": req_id, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


def make_notification(method: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    msg: dict[str, Any] = {"jsonrpc": JSONRPC_VERSION, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


def make_result(req_id: int | str | None, result: Any) -> dict[str, Any]:
    return {"jsonrpc": JSONRPC_VERSION, "id": req_id, "result": result}


def make_error(req_id: int | str | None, code: int, message: str, data: Any = None) -> dict[str, Any]:
    return {
        "jsonrpc": JSONRPC_VERSION,
        "id": req_id,
        "error": JsonRpcError(code=code, message=message, data=data).to_dict(),
    }


def encode_message(message: dict[str, Any]) -> bytes:
    """Encode a JSON-RPC message as strict RFC 8259 newline-delimited UTF-8 JSON."""
    return (
        json.dumps(message, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode("utf-8")


def decode_message(raw_line: bytes | str) -> dict[str, Any]:
    """Decode a single strict RFC 8259 newline-delimited JSON-RPC message."""
    if isinstance(raw_line, bytes):
        try:
            text = raw_line.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise JsonRpcError(PARSE_ERROR, f"Invalid UTF-8: {exc.reason}") from exc
    else:
        text = raw_line
    try:
        parsed = json.loads(text, parse_constant=_reject_json_constant)
    except (json.JSONDecodeError, ValueError) as exc:
        raise JsonRpcError(PARSE_ERROR, f"Invalid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise JsonRpcError(INVALID_REQUEST, "JSON-RPC message must be a JSON object")
    return parsed


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


class ConfigError(ValueError):
    """Raised when bridge configuration is invalid."""


class PermissionPolicy(str, Enum):
    """How the bridge answers ACP `session/request_permission` requests."""

    ALLOW_ONCE = "allow_once"
    ALLOW_ALWAYS = "allow_always"
    REJECT = "reject"
    CANCEL = "cancel"
    FORWARD = "forward"

    @classmethod
    def parse(cls, value: Any, default: PermissionPolicy = FORWARD) -> PermissionPolicy:
        if value is None:
            return default
        if not isinstance(value, str):
            raise ConfigError(
                f"Invalid permission_policy {value!r}; expected a string matching one of: "
                + ", ".join(p.value for p in cls)
            )
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            valid = ", ".join(p.value for p in cls)
            raise ConfigError(f"Invalid permission_policy {value!r}; expected one of: {valid}") from exc


_SECRET_CONTAINER_KEYS = frozenset({"env", "headers"})


def _redact_mcp_server(server: dict[str, Any]) -> dict[str, Any]:
    """Return a summary of an ACP `mcpServer` entry with secret values redacted."""
    redacted: dict[str, Any] = {}
    for key, value in server.items():
        if key in _SECRET_CONTAINER_KEYS:
            if isinstance(value, dict):
                redacted[key] = {k: "<redacted>" for k in value}
            elif isinstance(value, list):
                items: list[Any] = []
                for item in value:
                    if isinstance(item, dict) and "name" in item:
                        entry = dict(item)
                        if "value" in entry:
                            entry["value"] = "<redacted>"
                        items.append(entry)
                    else:
                        items.append("<redacted>")
                redacted[key] = items
            else:
                redacted[key] = "<redacted>"
        else:
            redacted[key] = value
    return redacted


@dataclass(frozen=True)
class AgentConfig:
    """Configuration for a single ACP agent subprocess."""

    name: str
    command: str
    args: tuple[str, ...] = ()
    env: dict[str, str] = field(default_factory=dict)
    cwd: str | None = None
    description: str = ""
    model: str | None = None
    mcp_servers: list[dict[str, Any]] | None = None
    permission_policy: PermissionPolicy | None = None
    timeout_seconds: float | None = None

    def resolved_env(self) -> dict[str, str]:
        merged = dict(os.environ)
        merged.update(self.env)
        return merged

    def to_summary(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "command": [self.command, *self.args],
            "description": self.description,
            "cwd": self.cwd,
            "model": self.model,
            "mcp_servers": (
                [_redact_mcp_server(s) for s in self.mcp_servers]
                if self.mcp_servers is not None
                else None
            ),
            "permission_policy": self.permission_policy.value if self.permission_policy else None,
            "timeout_seconds": self.timeout_seconds,
        }


@dataclass(frozen=True)
class BridgeConfig:
    """Top-level configuration for the ACP-MCP bridge server."""

    agents: dict[str, AgentConfig]
    default_agent: str | None = None
    default_timeout_seconds: float = 300.0
    permission_policy: PermissionPolicy = PermissionPolicy.FORWARD
    mcp_servers: list[dict[str, Any]] = field(default_factory=list)
    client_name: str = SERVER_NAME
    client_version: str = SERVER_VERSION

    def resolve_agent(self, name: str | None = None) -> AgentConfig:
        if name is not None and not name.strip():
            raise ConfigError("Agent name cannot be empty")
        target = name if name is not None else self.default_agent
        if not target:
            if len(self.agents) == 1:
                return next(iter(self.agents.values()))
            available = ", ".join(sorted(self.agents)) or "(none)"
            raise ConfigError(f"No agent specified and no default_agent configured. Available: {available}")
        agent = self.agents.get(target)
        if agent is None:
            available = ", ".join(sorted(self.agents)) or "(none)"
            raise ConfigError(f"Unknown agent {target!r}. Available: {available}")
        return agent

    def effective_policy(self, agent: AgentConfig) -> PermissionPolicy:
        return agent.permission_policy or self.permission_policy

    def effective_timeout(self, agent: AgentConfig) -> float:
        return agent.timeout_seconds if agent.timeout_seconds is not None else self.default_timeout_seconds

    def effective_mcp_servers(self, agent: AgentConfig) -> list[dict[str, Any]]:
        if agent.mcp_servers is not None:
            return list(agent.mcp_servers)
        return list(self.mcp_servers)


def _validate_mcp_servers(value: Any, field_name: str) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ConfigError(f"{field_name} must be a list of JSON objects")
    return list(value)


def parse_agent_spec(spec: str) -> AgentConfig:
    """Parse a CLI `--agent NAME=COMMAND [ARGS...]` specification."""
    if "=" not in spec:
        raise ConfigError(f"Invalid --agent spec {spec!r}; expected NAME=COMMAND [ARGS...]")
    name, cmdline = spec.split("=", 1)
    name = name.strip()
    if not name:
        raise ConfigError(f"Invalid --agent spec {spec!r}; agent name cannot be empty")
    try:
        tokens = shlex.split(cmdline)
    except ValueError as exc:
        raise ConfigError(f"Invalid --agent spec {spec!r}: {exc}") from exc
    if not tokens or not tokens[0].strip():
        raise ConfigError(f"Invalid --agent spec {spec!r}; command cannot be empty")
    return AgentConfig(name=name, command=tokens[0], args=tuple(tokens[1:]))


def _validate_positive_timeout(value: Any, field_name: str) -> float:
    return _validate_positive_finite(value, field_name, ConfigError)


def _parse_agent_dict(name: str, raw: Any) -> AgentConfig:
    if not isinstance(name, str) or not name.strip():
        raise ConfigError(f"Agent name must be a non-empty string, got {name!r}")
    if not isinstance(raw, dict):
        raise ConfigError(f"Agent {name!r} config must be a JSON object")
    command = raw.get("command")
    if not isinstance(command, str) or not command.strip():
        raise ConfigError(f"Agent {name!r} requires a non-empty string 'command'")
    raw_args = raw.get("args", [])
    if not isinstance(raw_args, list) or not all(isinstance(a, str) for a in raw_args):
        raise ConfigError(f"Agent {name!r} 'args' must be a list of strings")
    raw_env = raw.get("env", {})
    if not isinstance(raw_env, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in raw_env.items()
    ):
        raise ConfigError(f"Agent {name!r} 'env' must be an object mapping strings to strings")
    cwd = raw.get("cwd")
    if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
        raise ConfigError(f"Agent {name!r} 'cwd' must be a non-empty string or null")
    description = raw.get("description", "")
    if not isinstance(description, str):
        raise ConfigError(f"Agent {name!r} 'description' must be a string")
    model = raw.get("model")
    if model is not None and (not isinstance(model, str) or not model.strip()):
        raise ConfigError(f"Agent {name!r} 'model' must be a non-empty string or null")
    raw_mcp_servers = raw.get("mcp_servers")
    mcp_servers = (
        _validate_mcp_servers(raw_mcp_servers, f"agents.{name}.mcp_servers")
        if raw_mcp_servers is not None
        else None
    )
    policy_raw = raw.get("permission_policy")
    policy = PermissionPolicy.parse(policy_raw) if policy_raw is not None else None
    timeout_raw = raw.get("timeout_seconds")
    timeout = (
        _validate_positive_timeout(timeout_raw, f"agents.{name}.timeout_seconds")
        if timeout_raw is not None
        else None
    )
    return AgentConfig(
        name=name,
        command=command.strip(),
        args=tuple(raw_args),
        env=dict(raw_env),
        cwd=cwd,
        description=description,
        model=model.strip() if isinstance(model, str) else None,
        mcp_servers=mcp_servers,
        permission_policy=policy,
        timeout_seconds=timeout,
    )


def load_config(
    config_path: str | Path | None = None,
    *,
    cli_agents: list[str] | None = None,
    default_agent: str | None = None,
    permission_policy: str | None = None,
    default_timeout_seconds: float | None = None,
) -> BridgeConfig:
    """Load configuration from JSON file, env var, and CLI overrides."""
    agents: dict[str, AgentConfig] = {}
    file_default_agent: str | None = None
    file_policy = PermissionPolicy.FORWARD
    file_timeout = 300.0
    file_mcp_servers: list[dict[str, Any]] = []

    path = Path(config_path) if config_path else None
    if path is None:
        env_path = os.environ.get("ACP_MCP_CONFIG")
        if env_path:
            path = Path(env_path)

    if path is not None:
        if not path.is_file():
            raise ConfigError(f"Config file not found: {path}")
        try:
            text = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise ConfigError(f"Failed to read config file {path}: {exc}") from exc
        try:
            raw = json.loads(text, parse_constant=_reject_json_constant)
        except (json.JSONDecodeError, ValueError) as exc:
            raise ConfigError(f"Invalid JSON in config file {path}: {exc}") from exc
        if not isinstance(raw, dict):
            raise ConfigError(f"Config file {path} must contain a JSON object")
        raw_agents = raw.get("agents", {})
        if not isinstance(raw_agents, dict):
            raise ConfigError("'agents' must be a JSON object")
        for name, agent_raw in raw_agents.items():
            agents[name] = _parse_agent_dict(name, agent_raw)
        if "default_agent" in raw and raw["default_agent"] is not None:
            if not isinstance(raw["default_agent"], str) or not raw["default_agent"].strip():
                raise ConfigError("'default_agent' must be a non-empty string or null")
            file_default_agent = raw["default_agent"]
        if "permission_policy" in raw:
            file_policy = PermissionPolicy.parse(raw["permission_policy"])
        if "default_timeout_seconds" in raw and raw["default_timeout_seconds"] is not None:
            file_timeout = _validate_positive_timeout(
                raw["default_timeout_seconds"], "default_timeout_seconds"
            )
        if "mcp_servers" in raw and raw["mcp_servers"] is not None:
            file_mcp_servers = _validate_mcp_servers(raw["mcp_servers"], "mcp_servers")

    for spec in cli_agents or []:
        parsed = parse_agent_spec(spec)
        agents[parsed.name] = parsed

    if not agents:
        agents["opencode"] = AgentConfig(
            name="opencode",
            command="opencode",
            args=("acp",),
            description="OpenCode coding agent via ACP",
        )

    if default_agent is not None and not default_agent.strip():
        raise ConfigError("default_agent cannot be empty")
    effective_default = default_agent if default_agent is not None else file_default_agent
    if effective_default is not None and effective_default not in agents:
        available = ", ".join(sorted(agents))
        raise ConfigError(f"default_agent {effective_default!r} is not defined. Available: {available}")
    if effective_default is None and len(agents) == 1:
        effective_default = next(iter(agents))

    effective_policy = PermissionPolicy.parse(permission_policy, default=file_policy)
    effective_timeout = (
        _validate_positive_timeout(default_timeout_seconds, "default_timeout_seconds")
        if default_timeout_seconds is not None
        else file_timeout
    )

    return BridgeConfig(
        agents=agents,
        default_agent=effective_default,
        default_timeout_seconds=effective_timeout,
        permission_policy=effective_policy,
        mcp_servers=file_mcp_servers,
    )


# ---------------------------------------------------------------------------
# ACP v1 client
# ---------------------------------------------------------------------------


class AcpError(RuntimeError):
    """Raised when an ACP agent fails or violates the protocol."""


class AcpRpcError(AcpError):
    """Remote JSON-RPC error returned by an ACP agent subprocess.

    Subclasses `AcpError` so MCP tool handlers surface it as `isError: true`
    rather than confusing it with a local MCP JSON-RPC protocol error.
    """

    def __init__(self, code: int, rpc_message: str, data: Any = None) -> None:
        self.code = code
        self.rpc_message = rpc_message
        self.data = data
        detail = f"ACP agent error {code}: {rpc_message}"
        if data is not None:
            detail += f" ({data})"
        super().__init__(detail)


@dataclass
class ToolCallSummary:
    tool_call_id: str
    title: str = ""
    kind: str = ""
    status: str = ""

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"toolCallId": self.tool_call_id}
        if self.title:
            out["title"] = self.title
        if self.kind:
            out["kind"] = self.kind
        if self.status:
            out["status"] = self.status
        return out


@dataclass
class PromptTurnResult:
    session_id: str
    text: str
    stop_reason: str
    thoughts: str = ""
    tool_calls: list[dict[str, Any]] = field(default_factory=list)
    plan: list[dict[str, Any]] = field(default_factory=list)
    permission_events: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self, *, include_thoughts: bool = False) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "session_id": self.session_id,
            "stop_reason": self.stop_reason,
            "text": self.text,
        }
        if include_thoughts and self.thoughts:
            payload["thoughts"] = self.thoughts
        if self.tool_calls:
            payload["tool_calls"] = self.tool_calls
        if self.plan:
            payload["plan"] = self.plan
        if self.permission_events:
            payload["permission_events"] = self.permission_events
        return payload


def _normalize_tool_call_id(raw: Any) -> str:
    if isinstance(raw, str):
        return raw
    if _is_strict_int(raw):
        return str(raw)
    return ""


class _TurnCollector:
    def __init__(self, session_id: str) -> None:
        self.session_id = session_id
        self.text_parts: list[str] = []
        self.thought_parts: list[str] = []
        self.tool_calls: dict[str, ToolCallSummary] = {}
        self.tool_call_order: list[str] = []
        self.plan: list[dict[str, Any]] = []
        self.permission_events: list[dict[str, Any]] = []

    def add_update(self, update: dict[str, Any]) -> None:
        kind = update.get("sessionUpdate") or update.get("type")
        if kind == "agent_message_chunk":
            text = _extract_text(update.get("content"))
            if text:
                self.text_parts.append(text)
        elif kind == "agent_thought_chunk":
            text = _extract_text(update.get("content"))
            if text:
                self.thought_parts.append(text)
        elif kind == "tool_call":
            call_id = _normalize_tool_call_id(update.get("toolCallId"))
            if call_id:
                summary = ToolCallSummary(
                    tool_call_id=call_id,
                    title=str(update.get("title", "") or ""),
                    kind=str(update.get("kind", "") or ""),
                    status=str(update.get("status", "") or ""),
                )
                if call_id not in self.tool_calls:
                    self.tool_call_order.append(call_id)
                self.tool_calls[call_id] = summary
        elif kind == "tool_call_update":
            call_id = _normalize_tool_call_id(update.get("toolCallId"))
            if call_id:
                summary = self.tool_calls.get(call_id)
                if summary is None:
                    summary = ToolCallSummary(tool_call_id=call_id)
                    self.tool_calls[call_id] = summary
                    self.tool_call_order.append(call_id)
                if update.get("title"):
                    summary.title = str(update["title"])
                if update.get("kind"):
                    summary.kind = str(update["kind"])
                if update.get("status"):
                    summary.status = str(update["status"])
        elif kind == "plan":
            entries = update.get("entries")
            if isinstance(entries, list):
                self.plan = [e for e in entries if isinstance(e, dict)]

    def record_permission(self, event: dict[str, Any]) -> None:
        self.permission_events.append(event)

    def build_result(self, stop_reason: str) -> PromptTurnResult:
        return PromptTurnResult(
            session_id=self.session_id,
            text="".join(self.text_parts),
            thoughts="".join(self.thought_parts),
            stop_reason=stop_reason,
            tool_calls=[self.tool_calls[cid].to_dict() for cid in self.tool_call_order],
            plan=list(self.plan),
            permission_events=list(self.permission_events),
        )


def _extract_text(content: Any) -> str:
    if isinstance(content, dict):
        if content.get("type") == "text" and isinstance(content.get("text"), str):
            return content["text"]
    elif isinstance(content, str):
        return content
    return ""


def select_permission_outcome(
    options: list[dict[str, Any]],
    policy: PermissionPolicy,
) -> dict[str, Any]:
    """Choose an ACP `RequestPermissionOutcome` according to `policy`."""
    if policy == PermissionPolicy.CANCEL:
        return {"outcome": "cancelled"}

    if policy == PermissionPolicy.ALLOW_ALWAYS:
        preferred_kinds = ("allow_always", "allow_once")
    elif policy == PermissionPolicy.ALLOW_ONCE:
        preferred_kinds = ("allow_once", "allow_always")
    elif policy == PermissionPolicy.REJECT:
        preferred_kinds = ("reject_once", "reject_always")
    else:
        return {"outcome": "cancelled"}

    for wanted_kind in preferred_kinds:
        for opt in options:
            if not isinstance(opt, dict):
                continue
            if opt.get("kind") == wanted_kind and isinstance(opt.get("optionId"), str):
                return {"outcome": "selected", "optionId": opt["optionId"]}

    return {"outcome": "cancelled"}


@dataclass
class PendingPermission:
    """In-flight ACP `session/request_permission` awaiting host decision."""

    permission_id: str
    agent_name: str
    session_id: str
    upstream_session_id: str
    tool_call: dict[str, Any]
    options: list[dict[str, Any]]
    future: asyncio.Future[dict[str, Any]] = field(repr=False)
    task_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "permission_id": self.permission_id,
            "agent": self.agent_name,
            "session_id": self.session_id,
            "tool_call": self.tool_call,
            "options": self.options,
        }
        if self.task_id is not None:
            payload["task_id"] = self.task_id
        return payload


async def _terminate_and_reap(proc: asyncio.subprocess.Process | None) -> None:
    """Close stdin, terminate, and reap a subprocess without spurious kill()."""
    if proc is None:
        return
    try:
        if proc.stdin and not proc.stdin.is_closing():
            proc.stdin.close()
    except Exception:
        pass
    if proc.returncode is not None:
        return
    try:
        proc.terminate()
    except ProcessLookupError:
        return
    try:
        await asyncio.wait_for(proc.wait(), timeout=3.0)
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except Exception:
            pass


class AcpClient:
    """Manages one ACP agent subprocess and multiplexes its JSON-RPC sessions."""

    def __init__(
        self,
        config: AgentConfig,
        *,
        permission_policy: PermissionPolicy = PermissionPolicy.FORWARD,
        permission_handler: PermissionHandler | None = None,
        on_disconnect: DisconnectHandler | None = None,
        client_name: str = SERVER_NAME,
        client_version: str = SERVER_VERSION,
    ) -> None:
        self.config = config
        self.permission_policy = permission_policy
        self._permission_handler = permission_handler
        self._on_disconnect = on_disconnect
        self.client_name = client_name
        self.client_version = client_version

        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._write_lock = asyncio.Lock()
        self._lifecycle_lock = asyncio.Lock()
        self._generation = 0
        self._next_id = 1
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._collectors: dict[str, _TurnCollector] = {}
        self._stderr_tail: deque[str] = deque(maxlen=200)
        self._background_tasks: set[asyncio.Task[None]] = set()
        self._initialized = False
        self._closing = False
        self._closed = False
        self.agent_info: dict[str, Any] = {}
        self.agent_capabilities: dict[str, Any] = {}

    @property
    def generation(self) -> int:
        return self._generation

    @property
    def is_running(self) -> bool:
        return self._proc is not None and self._proc.returncode is None and self._initialized

    @property
    def stderr_summary(self) -> str:
        return "\n".join(self._stderr_tail)

    async def start(self) -> dict[str, Any]:
        if self._closed:
            raise AcpError(f"ACP agent {self.config.name!r} is closed")
        async with self._lifecycle_lock:
            if self._closed:
                raise AcpError(f"ACP agent {self.config.name!r} is closed")
            if self.is_running:
                return self.agent_info

            # Clean up any leftover resources from a prior crash before spawning.
            if (
                self._proc is not None
                or self._reader_task is not None
                or self._stderr_task is not None
                or self._background_tasks
            ):
                await self._close_locked(reason=f"ACP agent {self.config.name!r} restarting")

            self._closing = False
            self._generation += 1
            gen = self._generation
            self._stderr_tail.clear()
            self.agent_info = {}
            self.agent_capabilities = {}

            try:
                proc = await asyncio.create_subprocess_exec(
                    self.config.command,
                    *self.config.args,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    cwd=self.config.cwd,
                    env=self.config.resolved_env(),
                    limit=SUBPROCESS_STREAM_LIMIT,
                )
            except OSError as exc:
                raise AcpError(
                    f"Failed to start ACP agent {self.config.name!r} ({self.config.command}): {exc}"
                ) from exc

            self._proc = proc
            if self._closed or self._closing:
                await self._close_locked(reason=f"ACP agent {self.config.name!r} closed during startup")
                raise AcpError(f"ACP agent {self.config.name!r} closed during startup")

            self._reader_task = asyncio.create_task(
                self._read_loop(proc, gen), name=f"acp-read-{self.config.name}-{gen}"
            )
            self._stderr_task = asyncio.create_task(
                self._stderr_loop(proc, gen), name=f"acp-stderr-{self.config.name}-{gen}"
            )

            try:
                result = await self._request(
                    "initialize",
                    {
                        "protocolVersion": ACP_PROTOCOL_VERSION,
                        "clientCapabilities": {},
                        "clientInfo": {
                            "name": self.client_name,
                            "version": self.client_version,
                        },
                    },
                    timeout=30.0,
                    expected_gen=gen,
                )
            except BaseException as exc:
                stderr_text = await self._close_and_collect_stderr(
                    reason=f"ACP agent {self.config.name!r} failed during initialize"
                )
                if isinstance(exc, asyncio.CancelledError):
                    raise
                suffix = f"\nstderr:\n{stderr_text}" if stderr_text else ""
                raise AcpError(
                    f"ACP agent {self.config.name!r} failed during initialize: {exc}{suffix}"
                ) from exc

            if self._closed or self._closing or gen != self._generation or self._proc is not proc:
                await self._close_locked(reason=f"ACP agent {self.config.name!r} closed during initialize")
                raise AcpError(f"ACP agent {self.config.name!r} closed during initialize")

            if not isinstance(result, dict):
                await self._close_locked(reason=f"ACP agent {self.config.name!r} invalid initialize result")
                raise AcpError(f"ACP agent {self.config.name!r} returned invalid initialize result")

            self.agent_info = result.get("agentInfo") if isinstance(result.get("agentInfo"), dict) else {}
            self.agent_capabilities = (
                result.get("agentCapabilities") if isinstance(result.get("agentCapabilities"), dict) else {}
            )
            self._initialized = True
            return self.agent_info

    async def new_session(
        self,
        cwd: str,
        *,
        mcp_servers: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        await self.start()
        result = await self._request(
            "session/new",
            {"cwd": cwd, "mcpServers": list(mcp_servers or [])},
            timeout=60.0,
        )
        session_id = result.get("sessionId") if isinstance(result, dict) else None
        if not isinstance(session_id, str) or not session_id:
            raise AcpError(f"ACP agent {self.config.name!r} returned invalid session/new result: {result!r}")
        return result

    async def load_session(
        self,
        session_id: str,
        cwd: str,
        *,
        mcp_servers: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        await self.start()
        result = await self._request(
            "session/load",
            {"sessionId": session_id, "cwd": cwd, "mcpServers": list(mcp_servers or [])},
            timeout=60.0,
        )
        return result if isinstance(result, dict) else {}

    async def set_mode(self, session_id: str, mode_id: str) -> dict[str, Any]:
        await self.start()
        result = await self._request(
            "session/set_mode",
            {"sessionId": session_id, "modeId": mode_id},
            timeout=30.0,
        )
        return result if isinstance(result, dict) else {}

    async def set_config_option(self, session_id: str, config_id: str, value: Any) -> dict[str, Any]:
        await self.start()
        result = await self._request(
            "session/set_config_option",
            {"sessionId": session_id, "configId": config_id, "value": value},
            timeout=30.0,
        )
        return result if isinstance(result, dict) else {}

    async def set_model(
        self,
        session_id: str,
        model_id: str,
        *,
        config_options: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Set the active model via `session/set_model`, falling back to `session/set_config_option`."""
        await self.start()
        try:
            result = await self._request(
                "session/set_model",
                {"sessionId": session_id, "modelId": model_id},
                timeout=30.0,
            )
            return result if isinstance(result, dict) else {}
        except AcpRpcError as exc:
            if exc.code != METHOD_NOT_FOUND:
                raise
            config_id = _find_model_config_id(config_options) or "model"
            return await self.set_config_option(session_id, config_id, model_id)

    async def prompt(
        self,
        session_id: str,
        prompt_text: str | None = None,
        *,
        content_blocks: list[dict[str, Any]] | None = None,
        timeout: float = 300.0,
    ) -> PromptTurnResult:
        blocks = _validate_nonempty_prompt_blocks(prompt_text, content_blocks)
        await self.start()
        if session_id in self._collectors:
            raise AcpError(f"Session {session_id!r} already has an in-flight prompt")

        collector = _TurnCollector(session_id)
        self._collectors[session_id] = collector
        gen = self._generation
        try:
            result = await self._request(
                "session/prompt",
                {
                    "sessionId": session_id,
                    "prompt": blocks,
                },
                timeout=timeout,
                expected_gen=gen,
            )
            stop_reason = "end_turn"
            if isinstance(result, dict) and isinstance(result.get("stopReason"), str):
                stop_reason = result["stopReason"]
            return collector.build_result(stop_reason)
        except asyncio.TimeoutError:
            try:
                await self.cancel(session_id)
            except Exception:
                pass
            raise AcpError(f"Prompt on session {session_id!r} timed out after {timeout:.1f}s")
        except asyncio.CancelledError:
            if not self._closed and not self._closing and self.is_running:
                try:
                    await asyncio.wait_for(asyncio.shield(self.cancel(session_id)), timeout=0.5)
                except Exception:
                    pass
            raise
        finally:
            self._collectors.pop(session_id, None)

    async def cancel(self, session_id: str) -> None:
        if not self.is_running:
            return
        await self._send(
            make_notification("session/cancel", {"sessionId": session_id}),
            expected_gen=self._generation,
        )

    async def close(self) -> None:
        """Permanently terminate the ACP subprocess and fail any pending requests."""
        self._closed = True
        self._closing = True
        self._initialized = False
        # Fail pending requests immediately so an in-flight start() initialize unblocks.
        self._fail_pending(AcpError(f"ACP agent {self.config.name!r} closed"))
        async with self._lifecycle_lock:
            await self._close_locked(reason=f"ACP agent {self.config.name!r} closed")

    async def _close_and_collect_stderr(self, *, reason: str) -> str:
        """Close subprocess while still holding `_lifecycle_lock`, draining trailing stderr."""
        self._closing = True
        self._initialized = False
        await self._close_locked(reason=reason)
        return self.stderr_summary

    async def _close_locked(self, *, reason: str) -> None:
        self._initialized = False
        proc = self._proc
        reader_task = self._reader_task
        stderr_task = self._stderr_task
        bg_tasks = list(self._background_tasks)

        self._proc = None
        self._reader_task = None
        self._stderr_task = None
        self._background_tasks.clear()

        # Cancel background request tasks first (e.g. parked permission handlers).
        for task in bg_tasks:
            if not task.done():
                task.cancel()
        if bg_tasks:
            await asyncio.wait(bg_tasks, timeout=2.0)

        await _terminate_and_reap(proc)

        # Wait briefly for stderr_task to flush trailing diagnostics before cancelling it.
        if stderr_task is not None and not stderr_task.done():
            cancelled_by_caller = False
            try:
                await asyncio.wait_for(asyncio.shield(stderr_task), timeout=0.5)
            except asyncio.CancelledError:
                cancelled_by_caller = True
            except (asyncio.TimeoutError, Exception):
                pass
            if not stderr_task.done():
                stderr_task.cancel()
                try:
                    await stderr_task
                except (asyncio.CancelledError, Exception):
                    pass
            if cancelled_by_caller:
                raise asyncio.CancelledError()

        if reader_task is not None and not reader_task.done():
            reader_task.cancel()
            try:
                await reader_task
            except (asyncio.CancelledError, Exception):
                pass

        self._fail_pending(AcpError(reason))

    def _fail_pending(self, exc: Exception) -> None:
        pending = self._pending
        self._pending = {}
        for fut in pending.values():
            if not fut.done():
                fut.set_exception(exc)

    async def _send(self, message: dict[str, Any], *, expected_gen: int | None = None) -> None:
        data = encode_message(message)
        async with self._write_lock:
            if expected_gen is not None and expected_gen != self._generation:
                raise AcpError(f"ACP agent {self.config.name!r} restarted (stale generation)")
            proc = self._proc
            if (
                proc is None
                or proc.stdin is None
                or proc.stdin.is_closing()
                or proc.returncode is not None
            ):
                raise AcpError(f"ACP agent {self.config.name!r} is not running")
            try:
                proc.stdin.write(data)
                await proc.stdin.drain()
            except (OSError, RuntimeError) as exc:
                raise AcpError(f"Failed writing to ACP agent {self.config.name!r}: {exc}") from exc

    async def _request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout: float,
        expected_gen: int | None = None,
    ) -> Any:
        gen = self._generation if expected_gen is None else expected_gen
        req_id = self._next_id
        self._next_id += 1
        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = fut
        try:
            await self._send(make_request(req_id, method, params), expected_gen=gen)
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            self._pending.pop(req_id, None)

    async def _read_loop(self, proc: asyncio.subprocess.Process, gen: int) -> None:
        if proc.stdout is None:
            return
        unexpected_exit = False
        read_error: str | None = None
        try:
            while True:
                raw_line = await proc.stdout.readline()
                if not raw_line:
                    break
                if not raw_line.strip():
                    continue
                try:
                    message = decode_message(raw_line)
                except JsonRpcError as exc:
                    print(f"[acp-mcp:{self.config.name}] malformed JSON-RPC: {exc}", file=sys.stderr)
                    continue
                self._dispatch_message(message, gen)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            read_error = f"Read error from ACP agent {self.config.name!r}: {exc}"
        finally:
            if not self._closing and gen == self._generation and self._proc is proc:
                unexpected_exit = True
                self._initialized = False
                bg_tasks = list(self._background_tasks)
                self._background_tasks.clear()
                for task in bg_tasks:
                    if not task.done():
                        task.cancel()
                if bg_tasks:
                    await asyncio.wait(bg_tasks, timeout=1.0)
                await _terminate_and_reap(proc)
                if self._proc is proc:
                    self._proc = None
                stderr_task = self._stderr_task
                if stderr_task is not None and not stderr_task.done():
                    try:
                        await asyncio.wait_for(asyncio.shield(stderr_task), timeout=0.5)
                    except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                        stderr_task.cancel()
                        try:
                            await stderr_task
                        except (asyncio.CancelledError, Exception):
                            pass
                self._stderr_task = None
                detail = read_error or f"ACP agent {self.config.name!r} exited unexpectedly"
                if self._stderr_tail:
                    detail += f"\nstderr:\n{self.stderr_summary}"
                self._fail_pending(AcpError(detail))
        if unexpected_exit and self._on_disconnect is not None:
            try:
                self._on_disconnect(self.config.name, gen)
            except Exception as exc:
                print(f"[acp-mcp:{self.config.name}] on_disconnect failed: {exc}", file=sys.stderr)

    async def _stderr_loop(self, proc: asyncio.subprocess.Process, gen: int) -> None:
        if proc.stderr is None:
            return
        try:
            while True:
                raw_line = await proc.stderr.readline()
                if not raw_line:
                    break
                if gen != self._generation:
                    continue
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if line:
                    self._stderr_tail.append(line)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    def _dispatch_message(self, message: dict[str, Any], gen: int) -> None:
        has_id = "id" in message
        has_method = isinstance(message.get("method"), str)

        if has_id and not has_method:
            req_id = message.get("id")
            if _is_strict_int(req_id) and req_id in self._pending:
                fut = self._pending.pop(req_id)
                if fut.done():
                    return
                if "error" in message and isinstance(message["error"], dict):
                    err = message["error"]
                    raw_code = err.get("code")
                    code = raw_code if _is_strict_int(raw_code) else INTERNAL_ERROR
                    fut.set_exception(
                        AcpRpcError(
                            code=code,
                            rpc_message=str(err.get("message", "Unknown ACP error")),
                            data=err.get("data"),
                        )
                    )
                else:
                    fut.set_result(message.get("result"))
            return

        if has_method and not has_id:
            self._handle_notification(message["method"], message.get("params"))
            return

        if has_method and has_id:
            req_id = message["id"]
            if not _is_valid_rpc_id(req_id):
                print(
                    f"[acp-mcp:{self.config.name}] ignoring agent request with invalid id: {req_id!r}",
                    file=sys.stderr,
                )
                return
            task = asyncio.create_task(
                self._handle_agent_request(req_id, message["method"], message.get("params"), gen)
            )
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

    def _handle_notification(self, method: str, params: Any) -> None:
        if method != "session/update" or not isinstance(params, dict):
            return
        session_id = params.get("sessionId")
        update = params.get("update")
        if isinstance(session_id, str) and isinstance(update, dict):
            collector = self._collectors.get(session_id)
            if collector is not None:
                collector.add_update(update)

    async def _handle_agent_request(self, req_id: int | str, method: str, params: Any, gen: int) -> None:
        try:
            if method == "session/request_permission":
                if not isinstance(params, dict):
                    await self._send(
                        make_error(req_id, INVALID_PARAMS, "session/request_permission params must be an object"),
                        expected_gen=gen,
                    )
                    return

                options = params.get("options") if isinstance(params.get("options"), list) else []
                tool_call = params.get("toolCall") if isinstance(params.get("toolCall"), dict) else {}
                session_id = params.get("sessionId") if isinstance(params.get("sessionId"), str) else ""

                try:
                    if (
                        self.permission_policy == PermissionPolicy.FORWARD
                        and self._permission_handler is not None
                    ):
                        outcome = await self._permission_handler(
                            agent_name=self.config.name,
                            upstream_session_id=session_id,
                            tool_call=tool_call,
                            options=options,
                        )
                    else:
                        outcome = select_permission_outcome(options, self.permission_policy)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    print(
                        f"[acp-mcp:{self.config.name}] permission handler failed; returning cancelled: {exc}",
                        file=sys.stderr,
                    )
                    outcome = {"outcome": "cancelled"}

                if session_id:
                    collector = self._collectors.get(session_id)
                    if collector is not None:
                        collector.record_permission(
                            {
                                "toolCallId": tool_call.get("toolCallId"),
                                "title": tool_call.get("title"),
                                "policy": self.permission_policy.value,
                                "outcome": outcome,
                            }
                        )
                await self._send(make_result(req_id, {"outcome": outcome}), expected_gen=gen)
                return

            await self._send(
                make_error(req_id, METHOD_NOT_FOUND, f"Client method not supported by acp-mcp: {method}"),
                expected_gen=gen,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            print(f"[acp-mcp:{self.config.name}] failed handling {method}: {exc}", file=sys.stderr)


def _find_model_config_id(config_options: list[dict[str, Any]] | None) -> str | None:
    if not config_options:
        return None
    for opt in config_options:
        if not isinstance(opt, dict):
            continue
        opt_id = opt.get("id")
        category = opt.get("category")
        if isinstance(opt_id, str) and opt_id and (category == "model" or opt_id == "model"):
            return opt_id
    return None


# ---------------------------------------------------------------------------
# Session manager
# ---------------------------------------------------------------------------


def make_bridge_session_id(agent_name: str, upstream_session_id: str) -> str:
    """Return a collision-free bridge-scoped session ID for `(agent, upstream_id)`."""
    prefix = f"{agent_name}:"
    if upstream_session_id.startswith(prefix):
        return upstream_session_id
    return f"{prefix}{upstream_session_id}"


@dataclass
class SessionRecord:
    session_id: str
    upstream_session_id: str
    agent_name: str
    cwd: str
    available_modes: list[dict[str, Any]] = field(default_factory=list)
    current_mode_id: str | None = None
    available_models: list[dict[str, Any]] = field(default_factory=list)
    current_model_id: str | None = None
    config_options: list[dict[str, Any]] = field(default_factory=list)
    turns: int = 0

    def to_dict(self, *, agent_running: bool) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "session_id": self.session_id,
            "upstream_session_id": self.upstream_session_id,
            "agent": self.agent_name,
            "cwd": self.cwd,
            "turns": self.turns,
            "agent_running": agent_running,
        }
        if self.current_mode_id:
            payload["current_mode_id"] = self.current_mode_id
        if self.available_modes:
            payload["available_modes"] = self.available_modes
        if self.current_model_id:
            payload["current_model_id"] = self.current_model_id
        if self.available_models:
            payload["available_models"] = self.available_models
        if self.config_options:
            payload["config_options"] = self.config_options
        return payload


def resolve_cwd(cwd: str | None, fallback: str | None = None) -> str:
    if cwd is not None and not cwd.strip():
        raise AcpError("Working directory cannot be empty")
    candidate = cwd if cwd is not None else (fallback or os.getcwd())
    try:
        resolved = Path(candidate).expanduser().resolve()
        exists = resolved.exists()
        is_dir = resolved.is_dir()
    except (OSError, RuntimeError) as exc:
        raise AcpError(f"Invalid working directory {candidate!r}: {exc}") from exc
    if not exists:
        raise AcpError(f"Working directory does not exist: {resolved}")
    if not is_dir:
        raise AcpError(f"Working directory is not a directory: {resolved}")
    return str(resolved)


class SessionManager:
    def __init__(self, config: BridgeConfig) -> None:
        self.config = config
        self._clients: dict[str, AcpClient] = {}
        self._agent_locks: dict[str, asyncio.Lock] = {}
        self._creating_sessions: dict[str, int] = {}
        self._sessions: dict[str, SessionRecord] = {}
        self._pending_permissions: dict[str, PendingPermission] = {}
        self._active_prompts: set[str] = set()
        self._active_task_by_session: dict[str, str] = {}
        self._permission_counter = 0
        self._permission_notify_callback: PermissionNotifier | None = None
        self._task_state_callback: TaskStateCallback | None = None
        self._shutting_down = False
        self._lock = asyncio.Lock()

    def _agent_lock(self, agent_name: str) -> asyncio.Lock:
        lock = self._agent_locks.get(agent_name)
        if lock is None:
            lock = asyncio.Lock()
            self._agent_locks[agent_name] = lock
        return lock

    def set_permission_notifier(self, callback: PermissionNotifier | None) -> None:
        """Register an async callback invoked with a pending permission dict."""
        self._permission_notify_callback = callback

    def set_task_state_callback(self, callback: TaskStateCallback | None) -> None:
        """Register an async callback invoked when a task pauses for or resumes from permission."""
        self._task_state_callback = callback

    def _on_agent_disconnect(self, agent_name: str, gen: int) -> None:
        """Drop stale sessions and cancel pending permissions after unexpected agent exit."""
        client = self._clients.get(agent_name)
        if client is not None and client.generation != gen:
            return
        self._cancel_permissions_for(agent_name=agent_name)
        stale_ids = [sid for sid, rec in self._sessions.items() if rec.agent_name == agent_name]
        for sid in stale_ids:
            self._sessions.pop(sid, None)
            self._active_task_by_session.pop(sid, None)

    def cancel_task_permissions(self, task_id: str) -> None:
        """Cancel pending forwarded permissions owned by `task_id` and drop its session mapping."""
        for perm_id, pending in list(self._pending_permissions.items()):
            if pending.task_id != task_id:
                continue
            self._pending_permissions.pop(perm_id, None)
            if not pending.future.done():
                pending.future.set_result({"outcome": "cancelled"})
        for sid, mapped in list(self._active_task_by_session.items()):
            if mapped == task_id:
                self._active_task_by_session.pop(sid, None)

    async def _handle_forwarded_permission(
        self,
        *,
        agent_name: str,
        upstream_session_id: str,
        tool_call: dict[str, Any],
        options: list[dict[str, Any]],
    ) -> dict[str, Any]:
        if self._shutting_down:
            return {"outcome": "cancelled"}
        self._permission_counter += 1
        perm_id = f"perm_{self._permission_counter}"
        bridge_session_id = (
            make_bridge_session_id(agent_name, upstream_session_id) if upstream_session_id else ""
        )
        task_id = self._active_task_by_session.get(bridge_session_id) if bridge_session_id else None
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        pending = PendingPermission(
            permission_id=perm_id,
            agent_name=agent_name,
            session_id=bridge_session_id,
            upstream_session_id=upstream_session_id,
            tool_call=tool_call,
            options=options,
            future=fut,
            task_id=task_id,
        )
        self._pending_permissions[perm_id] = pending
        cancelled_by_teardown = False
        try:
            if task_id is not None and self._task_state_callback is not None:
                title = tool_call.get("title") if isinstance(tool_call.get("title"), str) else ""
                opt_ids = [
                    opt["optionId"]
                    for opt in options
                    if isinstance(opt, dict) and isinstance(opt.get("optionId"), str)
                ]
                opts_str = ", ".join(opt_ids) if opt_ids else "(none)"
                msg = f"Permission required ({perm_id}): {title or 'tool call'} — options: {opts_str}"
                try:
                    await self._task_state_callback(task_id, "input_required", msg)
                except Exception as exc:
                    print(f"[acp-mcp] failed updating task {task_id} for {perm_id}: {exc}", file=sys.stderr)
            if fut.done():
                return fut.result()
            if self._permission_notify_callback is not None and not self._shutting_down:
                try:
                    await self._permission_notify_callback(pending.to_dict())
                except Exception as exc:
                    print(f"[acp-mcp] failed notifying host about {perm_id}: {exc}", file=sys.stderr)
            return await fut
        except asyncio.CancelledError:
            cancelled_by_teardown = True
            return {"outcome": "cancelled"}
        finally:
            self._pending_permissions.pop(perm_id, None)
            if (
                not cancelled_by_teardown
                and task_id is not None
                and self._task_state_callback is not None
                and not self._shutting_down
                and not any(p.task_id == task_id for p in self._pending_permissions.values())
            ):
                try:
                    await self._task_state_callback(task_id, "working", "Resumed after permission response")
                except Exception as exc:
                    print(f"[acp-mcp] failed resuming task {task_id}: {exc}", file=sys.stderr)

    def list_permissions(self, session_id: str | None = None) -> list[dict[str, Any]]:
        if session_id is not None and not session_id:
            raise AcpError("session_id cannot be empty")
        return [
            p.to_dict()
            for p in self._pending_permissions.values()
            if session_id is None or p.session_id == session_id
        ]

    def respond_permission(
        self,
        permission_id: str,
        *,
        option_id: str | None = None,
        cancel: bool = False,
    ) -> dict[str, Any]:
        if cancel and option_id is not None:
            raise AcpError("respond_permission accepts either 'option_id' or cancel=true, not both")
        pending = self._pending_permissions.get(permission_id)
        if pending is None or pending.future.done():
            raise AcpError(f"Unknown or already-resolved permission_id: {permission_id!r}")
        if cancel:
            outcome: dict[str, Any] = {"outcome": "cancelled"}
        else:
            if not option_id:
                raise AcpError("respond_permission requires either 'option_id' or cancel=true")
            valid_ids = {
                opt.get("optionId")
                for opt in pending.options
                if isinstance(opt, dict) and isinstance(opt.get("optionId"), str)
            }
            if option_id not in valid_ids:
                valid_list = ", ".join(sorted(valid_ids)) if valid_ids else "(none)"
                raise AcpError(
                    f"Invalid option_id {option_id!r} for {permission_id!r}. Valid options: {valid_list}"
                )
            outcome = {"outcome": "selected", "optionId": option_id}
        # Pop atomically before resolving so concurrent duplicates cannot both succeed.
        self._pending_permissions.pop(permission_id, None)
        pending.future.set_result(outcome)
        return {
            "permission_id": permission_id,
            "session_id": pending.session_id,
            "outcome": outcome,
        }

    def _cancel_permissions_for(
        self,
        *,
        session_id: str | None = None,
        agent_name: str | None = None,
    ) -> None:
        for perm_id, pending in list(self._pending_permissions.items()):
            if session_id is not None and pending.session_id != session_id:
                continue
            if agent_name is not None and pending.agent_name != agent_name:
                continue
            self._pending_permissions.pop(perm_id, None)
            if not pending.future.done():
                pending.future.set_result({"outcome": "cancelled"})

    def list_agents(self) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        for name, agent_cfg in sorted(self.config.agents.items()):
            client = self._clients.get(name)
            entry = agent_cfg.to_summary()
            entry["is_default"] = name == self.config.default_agent
            entry["running"] = bool(client and client.is_running)
            entry["effective_permission_policy"] = self.config.effective_policy(agent_cfg).value
            entry["effective_timeout_seconds"] = self.config.effective_timeout(agent_cfg)
            if client and client.agent_info:
                entry["agent_info"] = client.agent_info
            entry["active_sessions"] = sum(
                1 for rec in self._sessions.values() if rec.agent_name == name
            )
            result.append(entry)
        return result

    def list_sessions(self, agent: str | None = None) -> list[dict[str, Any]]:
        if agent is not None and not agent.strip():
            raise AcpError("agent filter cannot be empty")
        items: list[dict[str, Any]] = []
        for rec in self._sessions.values():
            if agent is not None and rec.agent_name != agent:
                continue
            client = self._clients.get(rec.agent_name)
            items.append(rec.to_dict(agent_running=bool(client and client.is_running)))
        return items

    async def get_client(self, agent_name: str | None = None) -> AcpClient:
        agent_cfg = self.config.resolve_agent(agent_name)
        if self._shutting_down:
            raise AcpError("Bridge is shutting down")
        async with self._agent_lock(agent_cfg.name):
            if self._shutting_down:
                raise AcpError("Bridge is shutting down")
            client = self._clients.get(agent_cfg.name)
            if client is None:
                client = AcpClient(
                    agent_cfg,
                    permission_policy=self.config.effective_policy(agent_cfg),
                    permission_handler=self._handle_forwarded_permission,
                    on_disconnect=self._on_agent_disconnect,
                    client_name=self.config.client_name,
                    client_version=self.config.client_version,
                )
                self._clients[agent_cfg.name] = client
            await client.start()
            return client

    def _build_session_record(
        self,
        agent_name: str,
        upstream_session_id: str,
        cwd: str,
        payload: dict[str, Any],
    ) -> SessionRecord:
        available_modes: list[dict[str, Any]] = []
        current_mode_id: str | None = None
        modes = payload.get("modes")
        if isinstance(modes, dict):
            raw_avail = modes.get("availableModes")
            if isinstance(raw_avail, list):
                available_modes = [m for m in raw_avail if isinstance(m, dict)]
            if isinstance(modes.get("currentModeId"), str):
                current_mode_id = modes["currentModeId"]

        available_models: list[dict[str, Any]] = []
        current_model_id: str | None = None
        models = payload.get("models")
        if isinstance(models, dict):
            raw_models = models.get("availableModels")
            if isinstance(raw_models, list):
                available_models = [m for m in raw_models if isinstance(m, dict)]
            if isinstance(models.get("currentModelId"), str):
                current_model_id = models["currentModelId"]

        config_options: list[dict[str, Any]] = []
        raw_cfg_opts = payload.get("configOptions")
        if isinstance(raw_cfg_opts, list):
            config_options = [o for o in raw_cfg_opts if isinstance(o, dict)]

        bridge_session_id = make_bridge_session_id(agent_name, upstream_session_id)
        return SessionRecord(
            session_id=bridge_session_id,
            upstream_session_id=upstream_session_id,
            agent_name=agent_name,
            cwd=cwd,
            available_modes=available_modes,
            current_mode_id=current_mode_id,
            available_models=available_models,
            current_model_id=current_model_id,
            config_options=config_options,
        )

    async def start_session(
        self,
        *,
        agent: str | None = None,
        cwd: str | None = None,
        mode_id: str | None = None,
        model_id: str | None = None,
        mcp_servers: list[dict[str, Any]] | None = None,
    ) -> SessionRecord:
        if mode_id is not None and not mode_id:
            raise AcpError("mode_id cannot be empty")
        if model_id is not None and not model_id:
            raise AcpError("model_id cannot be empty")
        agent_cfg = self.config.resolve_agent(agent)
        resolved_cwd = resolve_cwd(cwd, fallback=agent_cfg.cwd)
        servers = mcp_servers if mcp_servers is not None else self.config.effective_mcp_servers(agent_cfg)

        self._creating_sessions[agent_cfg.name] = self._creating_sessions.get(agent_cfg.name, 0) + 1
        try:
            client = await self.get_client(agent_cfg.name)
            gen = client.generation
            created = await client.new_session(resolved_cwd, mcp_servers=servers)
            upstream_id = created["sessionId"]

            if self._shutting_down or self._clients.get(agent_cfg.name) is not client or client.generation != gen:
                raise AcpError(f"Agent {agent_cfg.name!r} was stopped while starting session")

            record = self._build_session_record(agent_cfg.name, upstream_id, resolved_cwd, created)
            self._sessions[record.session_id] = record
            try:
                if mode_id is not None:
                    await client.set_mode(upstream_id, mode_id)
                    record.current_mode_id = mode_id

                target_model = model_id if model_id is not None else agent_cfg.model
                if target_model is not None:
                    result = await client.set_model(
                        upstream_id, target_model, config_options=record.config_options
                    )
                    self._apply_config_options_result(record, result)
                    record.current_model_id = target_model
            except BaseException:
                self._sessions.pop(record.session_id, None)
                raise

            if self._shutting_down or self._clients.get(agent_cfg.name) is not client or client.generation != gen:
                self._sessions.pop(record.session_id, None)
                raise AcpError(f"Agent {agent_cfg.name!r} was stopped while configuring session")

            return record
        finally:
            remaining = self._creating_sessions.get(agent_cfg.name, 1) - 1
            if remaining <= 0:
                self._creating_sessions.pop(agent_cfg.name, None)
            else:
                self._creating_sessions[agent_cfg.name] = remaining

    async def load_session(
        self,
        session_id: str,
        *,
        agent: str | None = None,
        cwd: str | None = None,
        mcp_servers: list[dict[str, Any]] | None = None,
    ) -> SessionRecord:
        if not session_id:
            raise AcpError("session_id cannot be empty")
        agent_cfg = self.config.resolve_agent(agent)
        resolved_cwd = resolve_cwd(cwd, fallback=agent_cfg.cwd)
        servers = mcp_servers if mcp_servers is not None else self.config.effective_mcp_servers(agent_cfg)

        prefix = f"{agent_cfg.name}:"
        upstream_id = session_id[len(prefix) :] if session_id.startswith(prefix) else session_id
        if not upstream_id:
            raise AcpError("session_id cannot be empty")

        self._creating_sessions[agent_cfg.name] = self._creating_sessions.get(agent_cfg.name, 0) + 1
        try:
            client = await self.get_client(agent_cfg.name)
            gen = client.generation
            loaded = await client.load_session(upstream_id, resolved_cwd, mcp_servers=servers)

            if self._shutting_down or self._clients.get(agent_cfg.name) is not client or client.generation != gen:
                raise AcpError(f"Agent {agent_cfg.name!r} was stopped while loading session")

            record = self._build_session_record(agent_cfg.name, upstream_id, resolved_cwd, loaded)
            self._cancel_permissions_for(session_id=record.session_id)
            self._sessions[record.session_id] = record
            return record
        finally:
            remaining = self._creating_sessions.get(agent_cfg.name, 1) - 1
            if remaining <= 0:
                self._creating_sessions.pop(agent_cfg.name, None)
            else:
                self._creating_sessions[agent_cfg.name] = remaining

    def _apply_config_options_result(self, record: SessionRecord, result: dict[str, Any]) -> None:
        raw_opts = result.get("configOptions")
        if isinstance(raw_opts, list):
            record.config_options = [o for o in raw_opts if isinstance(o, dict)]

    async def set_mode(self, session_id: str, mode_id: str) -> SessionRecord:
        record = self._sessions.get(session_id)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        client = await self.get_client(record.agent_name)
        await client.set_mode(record.upstream_session_id, mode_id)
        record.current_mode_id = mode_id
        return record

    async def set_config_option(self, session_id: str, config_id: str, value: Any) -> SessionRecord:
        record = self._sessions.get(session_id)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        prev_model_cfg_id = _find_model_config_id(record.config_options)
        client = await self.get_client(record.agent_name)
        result = await client.set_config_option(record.upstream_session_id, config_id, value)
        self._apply_config_options_result(record, result)
        new_model_cfg_id = _find_model_config_id(record.config_options)
        if config_id in {prev_model_cfg_id, new_model_cfg_id, "model"} and isinstance(value, str):
            record.current_model_id = value
        return record

    async def set_model(self, session_id: str, model_id: str) -> SessionRecord:
        record = self._sessions.get(session_id)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        client = await self.get_client(record.agent_name)
        result = await client.set_model(
            record.upstream_session_id, model_id, config_options=record.config_options
        )
        self._apply_config_options_result(record, result)
        record.current_model_id = model_id
        return record

    async def prompt_session(
        self,
        session_id: str,
        prompt: str | None = None,
        *,
        content_blocks: list[dict[str, Any]] | None = None,
        timeout_seconds: float | None = None,
    ) -> PromptTurnResult:
        _validate_nonempty_prompt_blocks(prompt, content_blocks)
        record = self._sessions.get(session_id)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        agent_cfg = self.config.resolve_agent(record.agent_name)
        client = await self.get_client(record.agent_name)
        if self._sessions.get(session_id) is not record:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        if session_id in self._active_prompts:
            raise AcpError(f"Session {session_id!r} already has an in-flight prompt")

        timeout = timeout_seconds if timeout_seconds is not None else self.config.effective_timeout(agent_cfg)
        task_id = _CURRENT_TASK_ID.get()
        self._active_prompts.add(session_id)
        if task_id is not None:
            self._active_task_by_session[session_id] = task_id
        try:
            result = await client.prompt(
                record.upstream_session_id,
                prompt,
                content_blocks=content_blocks,
                timeout=timeout,
            )
        finally:
            self._cancel_permissions_for(session_id=session_id)
            self._active_prompts.discard(session_id)
            if task_id is not None and self._active_task_by_session.get(session_id) == task_id:
                self._active_task_by_session.pop(session_id, None)
        record.turns += 1
        result.session_id = record.session_id
        return result

    async def run_agent(
        self,
        prompt: str | None = None,
        *,
        content_blocks: list[dict[str, Any]] | None = None,
        agent: str | None = None,
        cwd: str | None = None,
        session_id: str | None = None,
        mode_id: str | None = None,
        model_id: str | None = None,
        mcp_servers: list[dict[str, Any]] | None = None,
        timeout_seconds: float | None = None,
    ) -> tuple[SessionRecord, PromptTurnResult]:
        # Validate prompt content before spawning agents, creating sessions, or mutating mode/model.
        _validate_nonempty_prompt_blocks(prompt, content_blocks)
        if session_id is not None:
            if not session_id:
                raise AcpError("session_id cannot be empty")
            if cwd is not None:
                raise AcpError("Cannot specify 'cwd' when continuing an existing 'session_id'")
            if mcp_servers is not None:
                raise AcpError("Cannot specify 'mcp_servers' when continuing an existing 'session_id'")
            record = self._sessions.get(session_id)
            if record is None:
                raise AcpError(f"Unknown session_id: {session_id!r}")
            if agent is not None and agent != record.agent_name:
                raise AcpError(
                    f"Session {session_id!r} belongs to agent {record.agent_name!r}, not {agent!r}"
                )
            if mode_id is not None:
                await self.set_mode(session_id, mode_id)
            if model_id is not None:
                await self.set_model(session_id, model_id)
        else:
            record = await self.start_session(
                agent=agent,
                cwd=cwd,
                mode_id=mode_id,
                model_id=model_id,
                mcp_servers=mcp_servers,
            )

        result = await self.prompt_session(
            record.session_id,
            prompt,
            content_blocks=content_blocks,
            timeout_seconds=timeout_seconds,
        )
        return record, result

    async def cancel_session(self, session_id: str) -> bool:
        record = self._sessions.get(session_id)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        self._cancel_permissions_for(session_id=session_id)
        client = self._clients.get(record.agent_name)
        if client is None or not client.is_running:
            return False
        await client.cancel(record.upstream_session_id)
        return True

    async def close_session(self, session_id: str, *, stop_if_idle: bool = False) -> dict[str, Any]:
        record = self._sessions.pop(session_id, None)
        if record is None:
            raise AcpError(f"Unknown session_id: {session_id!r}")
        self._cancel_permissions_for(session_id=session_id)
        self._active_task_by_session.pop(session_id, None)
        agent_stopped = False
        has_active = any(r.agent_name == record.agent_name for r in self._sessions.values())
        has_creating = self._creating_sessions.get(record.agent_name, 0) > 0
        if stop_if_idle and not has_active and not has_creating:
            agent_stopped = await self.stop_agent(record.agent_name)
        return {
            "closed_session_id": session_id,
            "agent": record.agent_name,
            "agent_stopped": agent_stopped,
        }

    async def stop_agent(self, agent_name: str) -> bool:
        agent_cfg = self.config.resolve_agent(agent_name)
        self._cancel_permissions_for(agent_name=agent_cfg.name)
        async with self._agent_lock(agent_cfg.name):
            client = self._clients.pop(agent_cfg.name, None)
            dropped = [sid for sid, rec in self._sessions.items() if rec.agent_name == agent_cfg.name]
            for sid in dropped:
                self._sessions.pop(sid, None)
                self._active_task_by_session.pop(sid, None)
            if client is None:
                return False
            await client.close()
            return True

    async def close_all(self) -> None:
        self._shutting_down = True
        self._cancel_permissions_for()
        self._active_task_by_session.clear()
        async with self._lock:
            agent_names = set(self._clients) | set(self._agent_locks)
        # Close each client outside per-agent locks so an in-flight start() unblocks immediately.
        clients: list[AcpClient] = []
        for name in list(agent_names):
            client = self._clients.pop(name, None)
            if client is not None:
                clients.append(client)
        self._sessions.clear()
        await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)


# ---------------------------------------------------------------------------
# MCP Tasks (2025-11-25 / SEP-1686)
# ---------------------------------------------------------------------------


class TaskStatus(str, Enum):
    """MCP `2025-11-25` task lifecycle states."""

    WORKING = "working"
    INPUT_REQUIRED = "input_required"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in {TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _extract_error_message(tool_result: dict[str, Any]) -> str:
    content = tool_result.get("content")
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str):
                text = block["text"].strip()
                if text:
                    return text if len(text) <= 240 else text[:237] + "..."
    return "Task failed"


def _parse_task_cursor(cursor: str | None) -> int:
    if cursor is None:
        return 0
    if not cursor or not cursor.isascii() or not cursor.isdigit() or len(cursor) > MAX_CURSOR_DIGITS:
        raise JsonRpcError(INVALID_PARAMS, f"Invalid cursor: {cursor!r}")
    try:
        return int(cursor)
    except ValueError as exc:
        raise JsonRpcError(INVALID_PARAMS, f"Invalid cursor: {cursor!r}") from exc


@dataclass
class TaskRecord:
    """In-memory record for one MCP `2025-11-25` asynchronous task."""

    task_id: str
    tool_name: str
    status: TaskStatus
    status_message: str
    created_at: str
    last_updated_at: str
    ttl_ms: int
    poll_interval_ms: int = DEFAULT_TASK_POLL_INTERVAL_MS
    done_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    start_gate: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    runner: asyncio.Task[None] | None = field(default=None, repr=False)
    on_cancel: Callable[[], None] | None = field(default=None, repr=False)
    result: dict[str, Any] | None = field(default=None, repr=False)
    rpc_error: JsonRpcError | None = field(default=None, repr=False)
    expires_at_monotonic: float | None = field(default=None, repr=False)

    def release(self) -> None:
        """Allow the background runner to proceed once CreateTaskResult is enqueued."""
        self.start_gate.set()

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "taskId": self.task_id,
            "status": self.status.value,
            "createdAt": self.created_at,
            "lastUpdatedAt": self.last_updated_at,
            "ttl": self.ttl_ms,
            "pollInterval": self.poll_interval_ms,
        }
        if self.status_message:
            payload["statusMessage"] = self.status_message
        return payload


class TaskManager:
    """Manages MCP `2025-11-25` task lifecycle, TTL retention, notifications, and results."""

    def __init__(self) -> None:
        self._tasks: dict[str, TaskRecord] = {}
        self._status_notifier: TaskStatusNotifier | None = None
        self._closing = False

    def set_status_notifier(self, callback: TaskStatusNotifier | None) -> None:
        self._status_notifier = callback

    def parse_task_params(self, raw_task: Any) -> int:
        if not isinstance(raw_task, dict):
            raise JsonRpcError(INVALID_PARAMS, "params.task must be an object")
        extra_keys = sorted(set(raw_task) - {"ttl"})
        if extra_keys:
            raise JsonRpcError(
                INVALID_PARAMS,
                f"Unexpected field(s) in params.task: {', '.join(extra_keys)}",
            )
        raw_ttl = raw_task.get("ttl")
        if raw_ttl is None:
            return DEFAULT_TASK_TTL_MS
        ttl_num = _validate_positive_finite(
            raw_ttl,
            "params.task.ttl",
            lambda msg: JsonRpcError(INVALID_PARAMS, msg),
        )
        return max(1, min(int(ttl_num), MAX_TASK_TTL_MS))

    def _prune_expired(self, *, reserve: int = 0) -> None:
        now = time.monotonic()
        expired = [
            tid
            for tid, rec in self._tasks.items()
            if rec.expires_at_monotonic is not None and rec.expires_at_monotonic <= now
        ]
        for tid in expired:
            self._tasks.pop(tid, None)
        limit = max(0, MAX_STORED_TASKS - reserve)
        if len(self._tasks) > limit:
            terminal = sorted(
                (rec for rec in self._tasks.values() if rec.status.is_terminal),
                key=lambda r: r.expires_at_monotonic if r.expires_at_monotonic is not None else float("inf"),
            )
            for rec in terminal:
                if len(self._tasks) <= limit:
                    break
                self._tasks.pop(rec.task_id, None)

    async def _emit_status(self, record: TaskRecord) -> None:
        if self._status_notifier is None:
            return
        try:
            await self._status_notifier(record.to_dict())
        except Exception as exc:
            print(f"[acp-mcp] failed emitting status for task {record.task_id}: {exc}", file=sys.stderr)

    def _transition(self, record: TaskRecord, status: TaskStatus, message: str) -> bool:
        if record.status.is_terminal:
            return False
        changed = record.status != status or record.status_message != message
        record.status = status
        record.status_message = message
        record.last_updated_at = _utc_now_iso()
        if status.is_terminal:
            record.expires_at_monotonic = time.monotonic() + (record.ttl_ms / 1000.0)
            record.done_event.set()
        return changed

    async def create_task(
        self,
        tool_name: str,
        ttl_ms: int,
        coro_factory: Callable[[], Awaitable[dict[str, Any]]],
        *,
        on_cancel: Callable[[str], None] | None = None,
        defer_start: bool = False,
    ) -> TaskRecord:
        if self._closing:
            raise JsonRpcError(INTERNAL_ERROR, "Bridge is shutting down")
        self._prune_expired(reserve=1)
        active_count = sum(1 for rec in self._tasks.values() if not rec.status.is_terminal)
        if active_count >= MAX_ACTIVE_TASKS:
            raise JsonRpcError(INTERNAL_ERROR, f"Too many active tasks (limit: {MAX_ACTIVE_TASKS})")
        now_iso = _utc_now_iso()
        task_id = secrets.token_urlsafe(16)
        record = TaskRecord(
            task_id=task_id,
            tool_name=tool_name,
            status=TaskStatus.WORKING,
            status_message=f"Running {tool_name}...",
            created_at=now_iso,
            last_updated_at=now_iso,
            ttl_ms=ttl_ms,
        )
        if on_cancel is not None:
            record.on_cancel = lambda: on_cancel(task_id)
        if not defer_start:
            record.start_gate.set()
        self._tasks[task_id] = record

        async def _run() -> None:
            token = _CURRENT_TASK_ID.set(task_id)
            changed = False
            try:
                await record.start_gate.wait()
                if record.status.is_terminal:
                    return
                tool_result = await coro_factory()
                if not record.status.is_terminal:
                    record.result = tool_result
                    if tool_result.get("isError") is True:
                        changed = self._transition(
                            record,
                            TaskStatus.FAILED,
                            _extract_error_message(tool_result),
                        )
                    else:
                        changed = self._transition(record, TaskStatus.COMPLETED, "Completed")
            except JsonRpcError as exc:
                if not record.status.is_terminal:
                    record.rpc_error = exc
                    changed = self._transition(record, TaskStatus.FAILED, exc.message)
            except asyncio.CancelledError:
                if not record.status.is_terminal:
                    changed = self._transition(record, TaskStatus.CANCELLED, "Task cancelled")
            except Exception as exc:
                if not record.status.is_terminal:
                    record.rpc_error = JsonRpcError(INTERNAL_ERROR, str(exc))
                    changed = self._transition(record, TaskStatus.FAILED, str(exc))
            finally:
                _CURRENT_TASK_ID.reset(token)
                if record.expires_at_monotonic is None:
                    record.expires_at_monotonic = time.monotonic() + (record.ttl_ms / 1000.0)
                record.done_event.set()
                if changed:
                    await self._emit_status(record)

        record.runner = asyncio.create_task(_run(), name=f"mcp-task-{task_id}")
        return record

    async def mark_input_required(self, task_id: str, message: str) -> None:
        record = self._tasks.get(task_id)
        if record is None or record.status.is_terminal:
            return
        if self._transition(record, TaskStatus.INPUT_REQUIRED, message):
            await self._emit_status(record)

    async def mark_working(self, task_id: str, message: str = "Working...") -> None:
        record = self._tasks.get(task_id)
        if record is None or record.status.is_terminal:
            return
        if self._transition(record, TaskStatus.WORKING, message):
            await self._emit_status(record)

    def get_task(self, task_id: str) -> TaskRecord:
        self._prune_expired()
        record = self._tasks.get(task_id)
        if record is None:
            raise JsonRpcError(INVALID_PARAMS, f"Unknown or expired taskId: {task_id!r}")
        return record

    def list_tasks(self, cursor: str | None = None) -> dict[str, Any]:
        self._prune_expired()
        offset = _parse_task_cursor(cursor)
        records = list(self._tasks.values())
        page = records[offset : offset + TASK_LIST_PAGE_SIZE]
        payload: dict[str, Any] = {"tasks": [rec.to_dict() for rec in page]}
        next_offset = offset + len(page)
        if next_offset < len(records):
            payload["nextCursor"] = str(next_offset)
        return payload

    async def get_result(self, task_id: str) -> dict[str, Any]:
        record = self.get_task(task_id)
        await record.done_event.wait()
        if record.rpc_error is not None:
            raise record.rpc_error
        if record.result is not None:
            out = dict(record.result)
            existing_meta = out.get("_meta")
            meta = dict(existing_meta) if isinstance(existing_meta, dict) else {}
            meta[RELATED_TASK_META_KEY] = {"taskId": task_id}
            out["_meta"] = meta
            return out
        if record.status == TaskStatus.CANCELLED:
            raise JsonRpcError(INTERNAL_ERROR, record.status_message or "Task was cancelled")
        raise JsonRpcError(INTERNAL_ERROR, record.status_message or "Task failed without result")

    async def cancel_task(self, task_id: str, *, emit_status: bool = True) -> TaskRecord:
        record = self.get_task(task_id)
        if record.status.is_terminal:
            raise JsonRpcError(
                INVALID_PARAMS,
                f"Cannot cancel task {task_id!r} in terminal status {record.status.value!r}",
            )
        changed = self._transition(record, TaskStatus.CANCELLED, "Task cancelled by client")
        if record.on_cancel is not None:
            try:
                record.on_cancel()
            except Exception as exc:
                print(f"[acp-mcp] on_cancel failed for task {task_id}: {exc}", file=sys.stderr)
        runner = record.runner
        if runner is not None and not runner.done():
            runner.cancel()
            await asyncio.wait({runner}, timeout=0.6)
        if changed and emit_status:
            await self._emit_status(record)
        return record

    def request_cancel_all(self) -> list[asyncio.Task[None]]:
        """Mark all tasks cancelled, unblock waiters, and schedule runner cancellation."""
        self._closing = True
        runners: list[asyncio.Task[None]] = []
        for record in list(self._tasks.values()):
            if not record.status.is_terminal:
                self._transition(record, TaskStatus.CANCELLED, "Bridge shutting down")
                if record.on_cancel is not None:
                    try:
                        record.on_cancel()
                    except Exception:
                        pass
            else:
                record.done_event.set()
            record.start_gate.set()
            if record.runner is not None and not record.runner.done():
                record.runner.cancel()
                runners.append(record.runner)
        return runners

    async def close_all(self) -> None:
        runners = self.request_cancel_all()
        if runners:
            await asyncio.wait(runners, timeout=3.0)


# ---------------------------------------------------------------------------
# MCP stdio server
# ---------------------------------------------------------------------------

TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "list_agents",
        "description": "List configured ACP agents (e.g. opencode), their commands, and running status.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "run_agent",
        "description": (
            "Send a task prompt to an ACP agent as a subagent. Starts the agent and creates a "
            "session automatically unless `session_id` is supplied to continue an existing session."
        ),
        "execution": {"taskSupport": "optional"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Task or instruction text for the ACP subagent."},
                "content_blocks": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Optional ACP content blocks (text, image, audio, resource, resource_link).",
                },
                "agent": {"type": "string", "minLength": 1, "description": "Configured agent name. Omit for default_agent."},
                "cwd": {"type": "string", "minLength": 1, "description": "Working directory for a new session (absolute, relative, or ~)."},
                "session_id": {"type": "string", "minLength": 1, "description": "Existing bridge session ID to continue."},
                "mode_id": {"type": "string", "minLength": 1, "description": "Optional ACP mode ID."},
                "model_id": {"type": "string", "minLength": 1, "description": "Optional ACP model ID."},
                "mcp_servers": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Optional ACP mcpServers list to pass on session/new.",
                },
                "timeout_seconds": {"type": "number", "exclusiveMinimum": 0, "description": "Optional prompt timeout in seconds."},
                "include_thoughts": {"type": "boolean", "description": "Include streamed thought text."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "start_session",
        "description": "Create a persistent ACP session for multi-turn subagent collaboration.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent": {"type": "string", "minLength": 1, "description": "Configured agent name. Omit for default_agent."},
                "cwd": {"type": "string", "minLength": 1, "description": "Working directory for the session."},
                "mode_id": {"type": "string", "minLength": 1, "description": "Optional ACP mode ID to activate."},
                "model_id": {"type": "string", "minLength": 1, "description": "Optional ACP model ID to activate."},
                "mcp_servers": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Optional ACP mcpServers list to pass on session/new.",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "load_session",
        "description": "Resume an existing ACP session via `session/load`.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Previously saved ACP session ID."},
                "agent": {"type": "string", "minLength": 1, "description": "Configured agent name. Omit for default_agent."},
                "cwd": {"type": "string", "minLength": 1, "description": "Working directory for the session."},
                "mcp_servers": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Optional ACP mcpServers list to pass on session/load.",
                },
            },
            "required": ["session_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "set_mode",
        "description": "Switch the active mode for an ACP session (`session/set_mode`).",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Active bridge session ID."},
                "mode_id": {"type": "string", "minLength": 1, "description": "Target mode ID."},
            },
            "required": ["session_id", "mode_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "set_config_option",
        "description": "Set an ACP session config option (`session/set_config_option`).",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Active bridge session ID."},
                "config_id": {"type": "string", "minLength": 1, "description": "Config option ID."},
                "value": {"description": "Config option value."},
            },
            "required": ["session_id", "config_id", "value"],
            "additionalProperties": False,
        },
    },
    {
        "name": "set_model",
        "description": "Switch the active model for an ACP session (`session/set_model`, with config-option fallback).",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Active bridge session ID."},
                "model_id": {"type": "string", "minLength": 1, "description": "Target model ID."},
            },
            "required": ["session_id", "model_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "list_permissions",
        "description": "List pending forwarded ACP `session/request_permission` requests awaiting a decision.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Optional bridge session ID filter."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "respond_permission",
        "description": "Approve, reject, or cancel a pending forwarded ACP permission request.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "permission_id": {"type": "string", "minLength": 1, "description": "Pending permission ID from list_permissions."},
                "option_id": {"type": "string", "minLength": 1, "description": "Chosen optionId from the request's options."},
                "cancel": {"type": "boolean", "description": "Set true to cancel the permission request."},
            },
            "required": ["permission_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "prompt_session",
        "description": "Send a follow-up prompt (text and/or ACP content blocks) to an active ACP session.",
        "execution": {"taskSupport": "optional"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Bridge session ID from start_session, load_session, or run_agent."},
                "prompt": {"type": "string", "description": "Follow-up prompt text."},
                "content_blocks": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Optional ACP content blocks (text, image, audio, resource, resource_link).",
                },
                "timeout_seconds": {"type": "number", "exclusiveMinimum": 0, "description": "Optional prompt timeout in seconds."},
                "include_thoughts": {"type": "boolean", "description": "Include streamed thought text."},
            },
            "required": ["session_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "cancel_session",
        "description": "Send ACP `session/cancel` to abort an in-flight prompt on a session.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Active bridge session ID to cancel."},
            },
            "required": ["session_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "list_sessions",
        "description": "List active ACP sessions managed by this bridge.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent": {"type": "string", "minLength": 1, "description": "Optional agent name filter."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "close_session",
        "description": "Close and remove a tracked ACP session.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "session_id": {"type": "string", "minLength": 1, "description": "Bridge session ID to close."},
                "stop_if_idle": {
                    "type": "boolean",
                    "description": "If true, terminate the agent subprocess when no sessions remain.",
                },
            },
            "required": ["session_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "stop_agent",
        "description": "Terminate a running ACP agent subprocess and drop its sessions.",
        "execution": {"taskSupport": "forbidden"},
        "inputSchema": {
            "type": "object",
            "properties": {
                "agent": {"type": "string", "minLength": 1, "description": "Configured agent name to stop."},
            },
            "required": ["agent"],
            "additionalProperties": False,
        },
    },
]

_TOOL_ALLOWED_KEYS: dict[str, frozenset[str]] = {
    tool["name"]: frozenset(tool["inputSchema"].get("properties", {}).keys())
    for tool in TOOL_DEFINITIONS
}
_TASK_SUPPORTED_TOOLS: frozenset[str] = frozenset(
    tool["name"]
    for tool in TOOL_DEFINITIONS
    if tool.get("execution", {}).get("taskSupport") in {"optional", "required"}
)


def _text_tool_result(payload: Any, *, is_error: bool = False) -> dict[str, Any]:
    text = payload if isinstance(payload, str) else json.dumps(payload, indent=2, ensure_ascii=False)
    return {"content": [{"type": "text", "text": text}], "isError": is_error}


def _require_str(args: dict[str, Any], key: str) -> str:
    value = args.get(key)
    if not isinstance(value, str) or not value:
        raise JsonRpcError(INVALID_PARAMS, f"Argument {key!r} must be a non-empty string")
    return value


def _optional_str(args: dict[str, Any], key: str) -> str | None:
    value = args.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise JsonRpcError(INVALID_PARAMS, f"Argument {key!r} must be a string")
    return value


def _optional_nonempty_str(args: dict[str, Any], key: str) -> str | None:
    value = _optional_str(args, key)
    if value is not None and not value:
        raise JsonRpcError(INVALID_PARAMS, f"Argument {key!r} must be a non-empty string")
    return value


def _optional_float(args: dict[str, Any], key: str) -> float | None:
    value = args.get(key)
    if value is None:
        return None
    return _validate_positive_finite(
        value,
        f"Argument {key!r}",
        lambda msg: JsonRpcError(INVALID_PARAMS, msg),
    )


def _optional_bool(args: dict[str, Any], key: str, default: bool = False) -> bool:
    value = args.get(key)
    if value is None:
        return default
    if not isinstance(value, bool):
        raise JsonRpcError(INVALID_PARAMS, f"Argument {key!r} must be a boolean")
    return value


def _optional_dict_list(args: dict[str, Any], key: str) -> list[dict[str, Any]] | None:
    value = args.get(key)
    if value is None:
        return None
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise JsonRpcError(INVALID_PARAMS, f"Argument {key!r} must be a list of objects")
    return list(value)


def _validate_allowed_keys(params: dict[str, Any], allowed: frozenset[str], context: str) -> None:
    extra_keys = sorted(set(params) - allowed)
    if extra_keys:
        raise JsonRpcError(
            INVALID_PARAMS,
            f"Unexpected parameter(s) for {context}: {', '.join(extra_keys)}",
        )


def _tool_definitions_for_version(protocol_version: str) -> list[dict[str, Any]]:
    if protocol_version == MCP_TASKS_VERSION:
        return TOOL_DEFINITIONS
    return [{k: v for k, v in tool.items() if k != "execution"} for tool in TOOL_DEFINITIONS]


class McpBridgeServer:
    def __init__(self, sessions: SessionManager) -> None:
        self.sessions = sessions
        self.tasks = TaskManager()
        self.sessions.set_task_state_callback(self._on_task_state_change)
        self._inflight: set[asyncio.Task[None]] = set()
        self._inflight_by_id: dict[int | str, asyncio.Task[None]] = {}
        self._protocol_version: str = DEFAULT_MCP_VERSION
        self._log_level: str = "debug"
        self._shutting_down = False
        self._pipe_broken = False
        self._defer_task_start = False

    def _tasks_enabled(self) -> bool:
        return self._protocol_version == MCP_TASKS_VERSION

    async def _on_task_state_change(self, task_id: str, state: str, message: str) -> None:
        if state == "input_required":
            await self.tasks.mark_input_required(task_id, message)
        elif state == "working":
            await self.tasks.mark_working(task_id, message)

    def _should_emit_log(self, level: str) -> bool:
        return LOG_LEVEL_ORDER.get(level, 0) >= LOG_LEVEL_ORDER.get(self._log_level, 0)

    def _handle_notification(self, method: str, params: Any) -> None:
        if method == "notifications/cancelled" and isinstance(params, dict):
            req_id = params.get("requestId")
            if _is_valid_rpc_id(req_id):
                task = self._inflight_by_id.get(req_id)
                if task is not None and not task.done():
                    task.cancel()

    async def handle_message(self, message: dict[str, Any]) -> dict[str, Any] | None:
        req_id = message.get("id")
        method = message.get("method")
        params = message.get("params")

        if not isinstance(method, str):
            return make_error(req_id, INVALID_REQUEST, "Missing or invalid 'method'") if "id" in message else None
        if "id" not in message:
            self._handle_notification(method, params)
            return None
        if not _is_valid_rpc_id(req_id):
            return make_error(None, INVALID_REQUEST, "Invalid request 'id'")
        if params is not None and not isinstance(params, dict):
            return make_error(req_id, INVALID_PARAMS, "'params' must be an object")

        params = params or {}
        try:
            if method == "initialize":
                requested = params.get("protocolVersion")
                version = requested if requested in SUPPORTED_MCP_VERSIONS else DEFAULT_MCP_VERSION
                self._protocol_version = version
                capabilities: dict[str, Any] = {
                    "tools": {"listChanged": False},
                    "logging": {},
                }
                if version == MCP_TASKS_VERSION:
                    capabilities["tasks"] = {
                        "list": {},
                        "cancel": {},
                        "requests": {"tools": {"call": {}}},
                    }
                return make_result(
                    req_id,
                    {
                        "protocolVersion": version,
                        "capabilities": capabilities,
                        "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                    },
                )
            if method == "ping":
                return make_result(req_id, {})
            if method == "logging/setLevel":
                level = params.get("level")
                if not isinstance(level, str) or level not in LOG_LEVEL_ORDER:
                    valid = ", ".join(LOG_LEVEL_ORDER)
                    raise JsonRpcError(INVALID_PARAMS, f"Invalid log level {level!r}; expected one of: {valid}")
                self._log_level = level
                return make_result(req_id, {})
            if method == "tools/list":
                return make_result(req_id, {"tools": _tool_definitions_for_version(self._protocol_version)})
            if method == "tools/call":
                return make_result(req_id, await self._handle_tool_call(params))
            if method == "tasks/get":
                if not self._tasks_enabled():
                    return make_error(req_id, METHOD_NOT_FOUND, f"Unknown MCP method: {method}")
                _validate_allowed_keys(params, frozenset({"taskId", "_meta"}), method)
                task_id = _require_str(params, "taskId")
                return make_result(req_id, self.tasks.get_task(task_id).to_dict())
            if method == "tasks/result":
                if not self._tasks_enabled():
                    return make_error(req_id, METHOD_NOT_FOUND, f"Unknown MCP method: {method}")
                _validate_allowed_keys(params, frozenset({"taskId", "_meta"}), method)
                task_id = _require_str(params, "taskId")
                return make_result(req_id, await self.tasks.get_result(task_id))
            if method == "tasks/list":
                if not self._tasks_enabled():
                    return make_error(req_id, METHOD_NOT_FOUND, f"Unknown MCP method: {method}")
                _validate_allowed_keys(params, frozenset({"cursor", "_meta"}), method)
                cursor: str | None = None
                if "cursor" in params:
                    cursor = _require_str(params, "cursor")
                return make_result(req_id, self.tasks.list_tasks(cursor=cursor))
            if method == "tasks/cancel":
                if not self._tasks_enabled():
                    return make_error(req_id, METHOD_NOT_FOUND, f"Unknown MCP method: {method}")
                _validate_allowed_keys(params, frozenset({"taskId", "_meta"}), method)
                task_id = _require_str(params, "taskId")
                return make_result(req_id, (await self.tasks.cancel_task(task_id)).to_dict())
            return make_error(req_id, METHOD_NOT_FOUND, f"Unknown MCP method: {method}")
        except JsonRpcError as exc:
            return make_error(req_id, exc.code, exc.message, exc.data)
        except Exception as exc:
            return make_error(req_id, INTERNAL_ERROR, str(exc))

    async def _handle_tool_call(self, params: dict[str, Any]) -> dict[str, Any]:
        name = params.get("name")
        if not isinstance(name, str) or not name:
            raise JsonRpcError(INVALID_PARAMS, "tools/call requires a non-empty string 'name'")
        allowed_keys = _TOOL_ALLOWED_KEYS.get(name)
        if allowed_keys is None:
            raise JsonRpcError(INVALID_PARAMS, f"Unknown tool: {name}")

        raw_args = params.get("arguments")
        if raw_args is None:
            arguments: dict[str, Any] = {}
        elif isinstance(raw_args, dict):
            arguments = raw_args
        else:
            raise JsonRpcError(INVALID_PARAMS, "tools/call 'arguments' must be an object")

        extra_keys = sorted(set(arguments) - allowed_keys)
        if extra_keys:
            raise JsonRpcError(
                INVALID_PARAMS,
                f"Unexpected argument(s) for tool {name!r}: {', '.join(extra_keys)}",
            )

        ttl_ms: int | None = None
        if "task" in params:
            if not self._tasks_enabled():
                raise JsonRpcError(
                    INVALID_PARAMS,
                    f"Tasks require protocolVersion {MCP_TASKS_VERSION!r}",
                )
            if name not in _TASK_SUPPORTED_TOOLS:
                raise JsonRpcError(INVALID_PARAMS, f"Tool {name!r} does not support task execution")
            ttl_ms = self.tasks.parse_task_params(params["task"])

        # For task-supported tools, validate argument types synchronously before spawning a task.
        if name == "run_agent":
            prompt_text = _optional_str(arguments, "prompt")
            content_blocks = _optional_dict_list(arguments, "content_blocks")
            agent_name = _optional_nonempty_str(arguments, "agent")
            cwd = _optional_nonempty_str(arguments, "cwd")
            session_id = _optional_nonempty_str(arguments, "session_id")
            mode_id = _optional_nonempty_str(arguments, "mode_id")
            model_id = _optional_nonempty_str(arguments, "model_id")
            mcp_servers = _optional_dict_list(arguments, "mcp_servers")
            timeout_seconds = _optional_float(arguments, "timeout_seconds")
            include_thoughts = _optional_bool(arguments, "include_thoughts", False)

            async def _exec_run_agent() -> dict[str, Any]:
                try:
                    record, turn = await self.sessions.run_agent(
                        prompt_text,
                        content_blocks=content_blocks,
                        agent=agent_name,
                        cwd=cwd,
                        session_id=session_id,
                        mode_id=mode_id,
                        model_id=model_id,
                        mcp_servers=mcp_servers,
                        timeout_seconds=timeout_seconds,
                    )
                    payload = turn.to_dict(include_thoughts=include_thoughts)
                    payload["agent"] = record.agent_name
                    payload["cwd"] = record.cwd
                    payload["turns"] = record.turns
                    if record.current_mode_id:
                        payload["current_mode_id"] = record.current_mode_id
                    if record.current_model_id:
                        payload["current_model_id"] = record.current_model_id
                    return _text_tool_result(payload)
                except (AcpError, ConfigError) as exc:
                    return _text_tool_result(str(exc), is_error=True)

            if ttl_ms is not None:
                task_record = await self.tasks.create_task(
                    name,
                    ttl_ms,
                    _exec_run_agent,
                    on_cancel=self.sessions.cancel_task_permissions,
                    defer_start=self._defer_task_start,
                )
                return {"task": task_record.to_dict()}
            return await _exec_run_agent()

        if name == "prompt_session":
            session_id = _require_str(arguments, "session_id")
            prompt_text = _optional_str(arguments, "prompt")
            content_blocks = _optional_dict_list(arguments, "content_blocks")
            timeout_seconds = _optional_float(arguments, "timeout_seconds")
            include_thoughts = _optional_bool(arguments, "include_thoughts", False)

            async def _exec_prompt_session() -> dict[str, Any]:
                try:
                    turn = await self.sessions.prompt_session(
                        session_id,
                        prompt_text,
                        content_blocks=content_blocks,
                        timeout_seconds=timeout_seconds,
                    )
                    return _text_tool_result(turn.to_dict(include_thoughts=include_thoughts))
                except (AcpError, ConfigError) as exc:
                    return _text_tool_result(str(exc), is_error=True)

            if ttl_ms is not None:
                task_record = await self.tasks.create_task(
                    name,
                    ttl_ms,
                    _exec_prompt_session,
                    on_cancel=self.sessions.cancel_task_permissions,
                    defer_start=self._defer_task_start,
                )
                return {"task": task_record.to_dict()}
            return await _exec_prompt_session()

        try:
            if name == "list_agents":
                return _text_tool_result({"agents": self.sessions.list_agents()})
            if name == "start_session":
                record = await self.sessions.start_session(
                    agent=_optional_nonempty_str(arguments, "agent"),
                    cwd=_optional_nonempty_str(arguments, "cwd"),
                    mode_id=_optional_nonempty_str(arguments, "mode_id"),
                    model_id=_optional_nonempty_str(arguments, "model_id"),
                    mcp_servers=_optional_dict_list(arguments, "mcp_servers"),
                )
                return _text_tool_result(record.to_dict(agent_running=True))
            if name == "load_session":
                record = await self.sessions.load_session(
                    _require_str(arguments, "session_id"),
                    agent=_optional_nonempty_str(arguments, "agent"),
                    cwd=_optional_nonempty_str(arguments, "cwd"),
                    mcp_servers=_optional_dict_list(arguments, "mcp_servers"),
                )
                return _text_tool_result(record.to_dict(agent_running=True))
            if name == "set_mode":
                record = await self.sessions.set_mode(
                    _require_str(arguments, "session_id"),
                    _require_str(arguments, "mode_id"),
                )
                return _text_tool_result(record.to_dict(agent_running=True))
            if name == "set_config_option":
                if "value" not in arguments:
                    raise JsonRpcError(INVALID_PARAMS, "Argument 'value' is required")
                record = await self.sessions.set_config_option(
                    _require_str(arguments, "session_id"),
                    _require_str(arguments, "config_id"),
                    arguments["value"],
                )
                return _text_tool_result(record.to_dict(agent_running=True))
            if name == "set_model":
                record = await self.sessions.set_model(
                    _require_str(arguments, "session_id"),
                    _require_str(arguments, "model_id"),
                )
                return _text_tool_result(record.to_dict(agent_running=True))
            if name == "list_permissions":
                return _text_tool_result(
                    {
                        "permissions": self.sessions.list_permissions(
                            session_id=_optional_nonempty_str(arguments, "session_id")
                        )
                    }
                )
            if name == "respond_permission":
                return _text_tool_result(
                    self.sessions.respond_permission(
                        _require_str(arguments, "permission_id"),
                        option_id=_optional_nonempty_str(arguments, "option_id"),
                        cancel=_optional_bool(arguments, "cancel", False),
                    )
                )
            if name == "cancel_session":
                session_id = _require_str(arguments, "session_id")
                return _text_tool_result(
                    {"session_id": session_id, "cancel_sent": await self.sessions.cancel_session(session_id)}
                )
            if name == "list_sessions":
                return _text_tool_result(
                    {"sessions": self.sessions.list_sessions(agent=_optional_nonempty_str(arguments, "agent"))}
                )
            if name == "close_session":
                return _text_tool_result(
                    await self.sessions.close_session(
                        _require_str(arguments, "session_id"),
                        stop_if_idle=_optional_bool(arguments, "stop_if_idle", False),
                    )
                )
            agent = _require_str(arguments, "agent")
            return _text_tool_result({"agent": agent, "stopped": await self.sessions.stop_agent(agent)})
        except (AcpError, ConfigError) as exc:
            return _text_tool_result(str(exc), is_error=True)

    async def serve_stdio(self) -> None:
        self._defer_task_start = True
        loop = asyncio.get_running_loop()
        use_thread_reader = False
        try:
            mode = os.fstat(sys.stdin.buffer.fileno()).st_mode
            use_thread_reader = stat.S_ISREG(mode)
        except OSError:
            use_thread_reader = True

        reader: asyncio.StreamReader | None = None
        if not use_thread_reader:
            try:
                reader = asyncio.StreamReader(limit=SUBPROCESS_STREAM_LIMIT)
                protocol = asyncio.StreamReaderProtocol(reader)
                await loop.connect_read_pipe(lambda: protocol, sys.stdin.buffer)
            except (ValueError, NotImplementedError, OSError):
                reader = None
                use_thread_reader = True

        def _sync_write(data: bytes) -> None:
            sys.stdout.buffer.write(data)
            sys.stdout.buffer.flush()

        # Single dedicated outbound writer task guarantees strict single-writer stdio framing
        # even if a request task is cancelled while stdout writes are in progress.
        write_queue: asyncio.Queue[bytes | None] = asyncio.Queue()

        async def _writer_loop() -> None:
            while True:
                item = await write_queue.get()
                if item is None:
                    break
                if self._pipe_broken:
                    continue
                try:
                    await asyncio.to_thread(_sync_write, item)
                except (BrokenPipeError, OSError):
                    self._pipe_broken = True

        writer_task = asyncio.create_task(_writer_loop(), name="mcp-stdout-writer")

        def _enqueue_response(response: dict[str, Any]) -> bool:
            if self._pipe_broken or self._shutting_down:
                return False
            write_queue.put_nowait(encode_message(response))
            return True

        async def _write_response(response: dict[str, Any]) -> None:
            _enqueue_response(response)

        async def _notify_permission(pending: dict[str, Any]) -> None:
            if not self._should_emit_log("warning"):
                return
            params: dict[str, Any] = {
                "level": "warning",
                "logger": SERVER_NAME,
                "data": {"event": "permission_requested", **pending},
            }
            if pending.get("task_id"):
                params["_meta"] = {RELATED_TASK_META_KEY: {"taskId": pending["task_id"]}}
            _enqueue_response(make_notification("notifications/message", params))

        async def _notify_task_status(task_dict: dict[str, Any]) -> None:
            _enqueue_response(make_notification("notifications/tasks/status", task_dict))

        self.sessions.set_permission_notifier(_notify_permission)
        self.tasks.set_status_notifier(_notify_task_status)

        async def _process_line(raw_line: bytes) -> None:
            try:
                message = decode_message(raw_line)
            except JsonRpcError as exc:
                await _write_response(make_error(None, exc.code, exc.message, exc.data))
                return

            req_id = message.get("id")
            has_id = "id" in message and isinstance(message.get("method"), str) and _is_valid_rpc_id(req_id)
            current_task = asyncio.current_task()
            if has_id and current_task is not None:
                self._inflight_by_id[req_id] = current_task
            created_task_id: str | None = None
            enqueued = False
            try:
                response = await self.handle_message(message)
                if response is not None:
                    res_obj = response.get("result")
                    if (
                        isinstance(res_obj, dict)
                        and isinstance(res_obj.get("task"), dict)
                        and isinstance(res_obj["task"].get("taskId"), str)
                    ):
                        created_task_id = res_obj["task"]["taskId"]
                    enqueued = _enqueue_response(response)
                    if created_task_id is not None:
                        if enqueued:
                            # Release runner only AFTER CreateTaskResult is enqueued so status
                            # notifications never overtake CreateTaskResult on stdout.
                            self.tasks.get_task(created_task_id).release()
                        else:
                            await self.tasks.cancel_task(created_task_id, emit_status=False)
            except asyncio.CancelledError:
                if created_task_id is not None and not enqueued:
                    try:
                        await self.tasks.cancel_task(created_task_id, emit_status=False)
                    except Exception:
                        pass
                raise
            finally:
                if has_id and self._inflight_by_id.get(req_id) is current_task:
                    self._inflight_by_id.pop(req_id, None)

        async def _read_next_line() -> bytes:
            if reader is not None:
                return await reader.readline()
            return await asyncio.to_thread(sys.stdin.buffer.readline, SUBPROCESS_STREAM_LIMIT + 1)

        try:
            while not self._pipe_broken:
                try:
                    raw_line = await _read_next_line()
                except (ValueError, asyncio.LimitOverrunError) as exc:
                    await _write_response(
                        make_error(None, INVALID_REQUEST, f"Input line exceeds size limit: {exc}")
                    )
                    break
                if not raw_line:
                    break
                if use_thread_reader and len(raw_line) > SUBPROCESS_STREAM_LIMIT and not raw_line.endswith(b"\n"):
                    await _write_response(
                        make_error(None, INVALID_REQUEST, "Input line exceeds size limit")
                    )
                    break
                if not raw_line.strip():
                    continue
                task = asyncio.create_task(_process_line(raw_line))
                self._inflight.add(task)
                task.add_done_callback(self._inflight.discard)
        finally:
            self._shutting_down = True
            # Cancel inflight tool calls and task runners synchronously, then close sessions
            # (killing subprocesses & cancelling permissions) BEFORE awaiting runners/inflight
            # so EOF while parked on a permission or stalled pipe exits immediately.
            inflight = list(self._inflight)
            for task in inflight:
                if not task.done():
                    task.cancel()
            runners = self.tasks.request_cancel_all()
            await self.sessions.close_all()
            pending_tasks = [*runners, *inflight]
            if pending_tasks:
                await asyncio.wait(pending_tasks, timeout=3.0)
            self._inflight.clear()
            self._inflight_by_id.clear()
            self._defer_task_start = False
            write_queue.put_nowait(None)
            try:
                await asyncio.wait_for(writer_task, timeout=2.0)
            except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                writer_task.cancel()
                try:
                    await writer_task
                except (asyncio.CancelledError, Exception):
                    pass


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="acp-mcp",
        description="Single-file MCP stdio server that bridges to ACP agents (such as opencode).",
    )
    parser.add_argument(
        "--config",
        metavar="PATH",
        help="Path to JSON bridge config file (or set ACP_MCP_CONFIG).",
    )
    parser.add_argument(
        "--agent",
        action="append",
        dest="agents",
        metavar="NAME=COMMAND [ARGS...]",
        help="Register an ACP agent command (repeatable), e.g. --agent opencode='opencode acp'.",
    )
    parser.add_argument(
        "--default-agent",
        metavar="NAME",
        help="Default agent name when callers omit the `agent` argument.",
    )
    parser.add_argument(
        "--permission-policy",
        choices=[p.value for p in PermissionPolicy],
        help="How to answer ACP session/request_permission requests (default: forward).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        metavar="SECONDS",
        help="Default prompt timeout in seconds (default: 300).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = load_config(
            args.config,
            cli_agents=args.agents,
            default_agent=args.default_agent,
            permission_policy=args.permission_policy,
            default_timeout_seconds=args.timeout,
        )
    except ConfigError as exc:
        print(f"acp-mcp config error: {exc}", file=sys.stderr)
        return 2

    server = McpBridgeServer(SessionManager(config))
    try:
        asyncio.run(server.serve_stdio())
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
