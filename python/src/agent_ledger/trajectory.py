"""Export Ledger or framework observations as Harbor RFC 0004 trajectories."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterator, Sequence
from typing import Any

from agent_ledger.ledger.observation import session_view
from agent_ledger.models import SessionView as LedgerSession
from agent_ledger.observation import Input, ModelCall, Node, Operation, SessionView, ToolCall, Turn

_NS = "org.compforge.agent-ledger"
Record = dict[str, Any]


def dumps_atif(
    view: LedgerSession | SessionView,
    *,
    agent_name: str | None = None,
    agent_version: str | None = None,
) -> str:
    """Encode one consolidated .atif.jsonl document, including its meta row."""
    records = project_atif(view, agent_name=agent_name, agent_version=agent_version)
    return "".join(json.dumps(r, ensure_ascii=False, allow_nan=False) + "\n" for r in records)


# +spec=`Framework adapters own native decoding. ATIF exports only observed facts.`
# +link=docs/observation.md
def project_atif(
    view: LedgerSession | SessionView,
    *,
    agent_name: str | None = None,
    agent_version: str | None = None,
) -> list[Record]:
    """Return ATIF-v2.0 records in wire order, grouped by explicit Run."""
    ledger = isinstance(view, LedgerSession)
    observed = session_view(view) if isinstance(view, LedgerSession) else view
    session_id = observed.session.id
    agent = {"name": agent_name or observed.session.source}
    if agent_version:
        agent["version"] = agent_version
    provenance = observed.model_dump(mode="json", exclude={"nodes"})
    records: list[Record] = [
        {"type": "meta", "meta": {"schema_version": "ATIF-v2.0", "document_type": "trajectories"}},
        {
            "type": "session",
            "session_id": session_id,
            "session": {"extensions": {_NS: provenance}},
        },
    ]
    groups: dict[str | None, list[tuple[Node, str | None]]] = defaultdict(list)
    for node, run_id, turn_id in _walk(observed.nodes):
        groups[run_id].append((node, turn_id))
    for run_id, nodes in groups.items():
        identity = run_id or session_id
        scope = {"session_id": session_id, "trajectory_id": identity}
        body: Record = {"agent": agent}
        steps = _steps(nodes, body, ledger)
        if run_id is None and not steps:
            # A Session header alongside explicit Runs is provenance, not another Run.
            provenance["nodes"] = body["extensions"][_NS]["nodes"]
            continue
        if run_id is None and identity in groups:
            raise ValueError("unscoped Session path conflicts with a Run ID")
        if "parent_trajectory_id" not in body:
            body.update(ancestor_trajectory_ids=[], trajectory_depth=0)
        body["step_count"] = len(steps)
        if steps:
            body["first_step_id"] = 1
        records.append({"type": "trajectory", **scope, "trajectory": body})
        for index, step in enumerate(steps, 1):
            records.append({"type": "step", **scope, "step": {"step_id": index, **step}})
    return records


def _walk(
    nodes: Sequence[Node], run_id: str | None = None, turn_id: str | None = None
) -> Iterator[tuple[Node, str | None, str | None]]:
    for node in nodes:
        owner = node.run_id or run_id
        yield node, owner, turn_id
        if isinstance(node, (Operation, Turn)):
            yield from _walk(node.nodes, owner, node.id if isinstance(node, Turn) else turn_id)


def _parts(value: Any) -> list[Record]:
    if isinstance(value, dict) and "role" in value and "content" in value:
        value = value["content"]
    if isinstance(value, list):
        return [part for item in value for part in _parts(item)]
    if (
        isinstance(value, dict)
        and value.get("type") == "text"
        and isinstance(value.get("text"), str)
    ):
        return [{"type": "text", "text": value["text"]}]
    if (
        isinstance(value, dict)
        and value.get("type") == "thinking"
        and isinstance(value.get("thinking"), str)
    ):
        return [{"type": "reasoning", "reasoning": {"text": value["thinking"]}}]
    if isinstance(value, str):
        return [{"type": "text", "text": value}]
    if isinstance(value, dict):
        return [{"type": "data", "data": value}]
    return [{"type": "data", "data": {"value": value}}]


def _facts(node: Node) -> Record:
    facts: Record = {"extensions": {_NS: node.model_dump(mode="json", exclude={"nodes"})}}
    if node.started_at:
        facts["start_time"] = node.started_at
    if node.finished_at:
        facts["end_time"] = node.finished_at
    if isinstance(node, (ModelCall, ToolCall)) and node.response and node.response.error:
        error = node.response.error
        facts["error"] = {"code": error.code or error.type, "message": error.message}
    return facts


def _inference(node: ModelCall) -> Record:
    step: Record = {"source": "agent", **_facts(node)}
    response = node.response
    model = (response and response.model) or (node.request and node.request.model)
    if model:
        step["model"] = {"name": model.id}
        if model.provider:
            step["model"]["provider"] = model.provider
    if node.status == "failed" or "error" in step:
        step["stop_reason"] = "errored"
    elif node.status == "cancelled":
        step["stop_reason"] = "cancelled"
    if not response:
        return step
    if "output" in response.model_fields_set:
        output = response.output
        if isinstance(output, dict) and "content" in output:
            output = output["content"]
        step["content"] = _parts(output)
    if response.finish_reason:
        step.setdefault("stop_reason", response.finish_reason)
    usage = response.usage
    metrics: Record = {}
    if usage:
        if usage.input_tokens is not None:
            read, write = usage.cache_read_input_tokens, usage.cache_write_input_tokens
            total_input = usage.input_tokens
            # Only add exclusive cache counters when the recorded total confirms their scope.
            cache = (read or 0) + (write or 0)
            if (
                usage.output_tokens is not None
                and usage.total_tokens == total_input + cache + usage.output_tokens
            ):
                total_input += cache
            metrics["input_tokens"] = total_input
            if cache <= total_input:
                if read is not None:
                    metrics["cache_read_tokens"] = read
                if write is not None:
                    metrics["cache_write_tokens"] = write
        if usage.output_tokens is not None:
            metrics["output_tokens"] = usage.output_tokens
    if response.provider_request_id:
        metrics["response_id"] = response.provider_request_id
    if metrics:
        step["metrics"] = metrics
    return step


def _action(node: ToolCall) -> Record:
    name = node.request.tool_name if node.request else None
    action: Record = {
        "action_id": node.id,
        "type": "tool",
        "name": name or node.name or "unknown",
        **_facts(node),
    }
    if node.request and isinstance(node.request.input, dict):
        action["arguments"] = node.request.input
    if node.response and "output" in node.response.model_fields_set:
        action["output"] = _parts(node.response.output)
    if "error" in action or node.status == "failed":
        action["errored"] = True
    return action


def _steps(nodes: list[tuple[Node, str | None]], body: Record, ledger: bool) -> list[Record]:
    steps: list[Record] = []
    models = {n.id: _inference(n) for n, _ in nodes if isinstance(n, ModelCall)}
    turn_models: dict[str, list[str]] = defaultdict(list)
    for node, turn in nodes:
        if turn and isinstance(node, ModelCall):
            turn_models[turn].append(node.id)
    other: list[Record] = []
    for node, turn in nodes:
        if isinstance(node, Input):
            steps.append({"source": "user", "content": _parts(node.content), **_facts(node)})
        elif isinstance(node, ModelCall):
            steps.append(models[node.id])
        elif isinstance(node, ToolCall):
            owner = node.model_call_id
            if not owner and ledger and turn and len(turn_models[turn]) == 1:
                owner = turn_models[turn][0]
            target = models.get(owner) if owner else None
            if target is None:
                # No evidence for an inference: keep the action without fabricating a model call.
                target = {"source": "system"}
                steps.append(target)
            target.setdefault("actions", []).append(_action(node))
            content = target.setdefault("content", [])
            marker = {"type": "action", "action_id": node.id}
            for i, part in enumerate(content):
                proposal = part.get("data", {})
                if (
                    node.tool_call_id
                    and proposal.get("type") == "toolCall"
                    and proposal.get("id") == node.tool_call_id
                ):
                    content[i] = marker
                    break
            else:
                content.append(marker)
        else:
            other.append(node.model_dump(mode="json", exclude={"nodes"}))
            if not isinstance(node, Operation):
                continue
            if node.operation == "run.started" and isinstance(node.data, dict):
                if parent := node.data.get("parent_run_id"):
                    body["parent_trajectory_id"] = parent
                for message in node.data.get("messages") or []:
                    if isinstance(message, dict) and message.get("role") in ("user", "system"):
                        steps.append(
                            {"source": message["role"], "content": _parts(message.get("content"))}
                        )
            elif node.operation in {"run.completed", "run.failed", "run.cancelled"}:
                body["status"] = node.operation.split(".")[1]
            elif node.operation in {
                "compact",
                "context.compact",
                "pi.compaction",
                "system_context",
            }:
                system_step: Record = {
                    "source": "system",
                    "content": _parts(node.data),
                    **_facts(node),
                }
                if node.operation != "system_context":
                    system_step["compaction"] = {}
                steps.append(system_step)
    if other:
        body["extensions"] = {_NS: {"nodes": other}}
    return steps
