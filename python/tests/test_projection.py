import json
from pathlib import Path

from agent_ledger import Actor, LaneRecorder, dumps_atif, project_atif
from agent_ledger.common import CallRequest, CallResponse
from agent_ledger.observation import ModelCall, SessionView, ToolCall
from agent_ledger.stores.memory import MemoryEventStore


async def test_atif_projection_uses_action_type_and_attempt_events() -> None:
    store = MemoryEventStore()
    recorder = await LaneRecorder.open(
        store=store,
        session_id="session",
        run_id="run",
        actor=Actor(type="agent"),
    )
    await recorder.start_run(payload={"messages": [{"role": "user", "content": "hello"}]})
    turn = await recorder.start_turn()
    model = await recorder.before_model_call(
        turn,
        payload=CallRequest.model_validate(
            {"model": {"id": "test-model"}, "input": [{"role": "user"}]}
        ),
    )
    await recorder.model_completed(
        model,
        payload=CallResponse.model_validate(
            {"output": {"role": "assistant", "content": "checking"}}
        ),
    )
    tool = await recorder.before_tool_call(
        turn,
        action_key="call-1",
        payload=CallRequest.model_validate({"tool_name": "lookup", "input": {"q": "x"}}),
    )
    await recorder.tool_completed(tool, payload=CallResponse.model_validate({"output": "done"}))

    rows = project_atif(await store.load_session("session"))
    assert [r["type"] for r in rows] == ["meta", "session", "trajectory", "step", "step"]
    assert rows[2]["trajectory_id"] == "run"
    assert rows[3]["step"]["content"][0]["text"] == "hello"
    step = rows[4]["step"]
    assert step["step_id"] == 2 and step["model"]["name"] == "test-model"
    action = step["actions"][0]
    assert action["name"] == "lookup"
    assert action["output"] == [{"type": "text", "text": "done"}]
    assert step["content"][-1]["action_id"] == action["action_id"]


def test_framework_session_exports_consolidated_wire_records() -> None:
    path = Path(__file__).parents[2] / "conformance/vectors/session-view.json"
    view = SessionView.model_validate_json(path.read_text())
    before = view.model_dump_json()
    rows = [json.loads(line) for line in dumps_atif(view).splitlines()]
    assert rows[0]["meta"] == {"schema_version": "ATIF-v2.0", "document_type": "trajectories"}
    assert rows[1]["session_id"] == "native-session"
    assert [r["step"]["step_id"] for r in rows[3:]] == list(range(1, len(rows) - 2))
    assert rows[4]["step"]["metrics"]["input_tokens"] == 0
    assert view.model_dump_json() == before


def test_calls_keep_explicit_ownership_and_distinct_attempts() -> None:
    def tool(identity: str, owner: str | None) -> ToolCall:
        return ToolCall(
            id=identity,
            model_call_id=owner,
            tool_call_id="reused",
            name="read",
            response=CallResponse(output="result"),
        )

    view = SessionView.model_validate(
        {
            "session": {"source": "test", "id": "s"},
            "nodes": [
                ModelCall(id="m1"),
                ModelCall(id="m2"),
                tool("a", "m1"),
                tool("b", "m2"),
                tool("c", None),
            ],
        }
    )
    steps = [r["step"] for r in project_atif(view) if r["type"] == "step"]
    assert [s["actions"][0]["action_id"] for s in steps] == ["a", "b", "c"]
    assert steps[-1]["source"] == "system"


def test_structured_output_and_inclusive_cache_accounting() -> None:
    view = SessionView.model_validate(
        {
            "session": {"source": "pi", "id": "example"},
            "nodes": [
                {
                    "kind": "model_call",
                    "id": "m",
                    "response": {
                        "output": {
                            "content": [
                                {"type": "toolCall", "id": "t"},
                                {"type": "text", "text": "after"},
                            ]
                        },
                        "usage": {
                            "input_tokens": 4,
                            "cache_read_input_tokens": 7,
                            "output_tokens": 2,
                            "total_tokens": 13,
                        },
                    },
                },
                {
                    "kind": "tool_call",
                    "id": "a",
                    "name": "read",
                    "model_call_id": "m",
                    "tool_call_id": "t",
                    "response": {
                        "output": {
                            "role": "toolResult",
                            "content": [{"type": "text", "text": "result"}],
                        }
                    },
                },
            ],
        }
    )
    step = project_atif(view)[3]["step"]
    assert step["metrics"] == {"input_tokens": 11, "cache_read_tokens": 7, "output_tokens": 2}
    assert step["content"] == [
        {"type": "action", "action_id": "a"},
        {"type": "text", "text": "after"},
    ]
    assert step["actions"][0]["output"] == [{"type": "text", "text": "result"}]


def test_session_header_does_not_create_a_run() -> None:
    view = SessionView.model_validate(
        {
            "session": {"source": "agentgo", "id": "s"},
            "nodes": [
                {"kind": "operation", "id": "header", "operation": "agentgo.session_start"},
                {"kind": "model_call", "id": "model", "run_id": "run-1"},
                {"kind": "model_call", "id": "next", "run_id": "run-2"},
            ],
        }
    )
    rows = project_atif(view)
    assert [r["trajectory_id"] for r in rows if r["type"] == "trajectory"] == ["run-1", "run-2"]
    assert (
        rows[1]["session"]["extensions"]["org.compforge.agent-ledger"]["nodes"][0]["id"] == "header"
    )
