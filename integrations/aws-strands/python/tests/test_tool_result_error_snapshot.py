"""A failed backend tool stays marked as failed in MESSAGES_SNAPSHOT (#3701).

Strands reports a tool failure only through ``toolResult.status``; AG-UI's
``ToolMessage.error`` is the field a client reads for it. The adapter must
carry it across, the same way a client's ``ToolMessage.error`` travels the
other direction into Bedrock's ``toolResult.status`` (#2363).
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from ag_ui.core import EventType, RunAgentInput, UserMessage
from strands.tools.registry import ToolRegistry

from ag_ui_strands.agent import StrandsAgent
from ag_ui_strands.config import StrandsAgentConfig


def _build_agent(thread_id: str, tool_result: dict) -> StrandsAgent:
    template = MagicMock()
    template.model = MagicMock()
    template.system_prompt = "You are helpful"
    template.tool_registry.registry = {}
    template.record_direct_tool_call = True

    agent = StrandsAgent(template, name="test-agent", config=StrandsAgentConfig())
    inner = MagicMock()
    inner.tool_registry = ToolRegistry()
    inner.session_manager = None

    async def _stream(_message):
        yield {
            "current_tool_use": {
                "name": "backend_tool",
                "toolUseId": "backend-1",
                "input": {},
            }
        }
        yield {"event": {"contentBlockStop": {}}}
        yield {
            "message": {
                "role": "user",
                "content": [{"toolResult": tool_result}],
            }
        }

    inner.stream_async = _stream
    agent._agents_by_thread[thread_id] = inner
    return agent


async def _last_snapshot_tool_message(tool_result: dict):
    thread_id = f"tool-error-{id(tool_result)}"
    agent = _build_agent(thread_id, tool_result)
    input_data = RunAgentInput(
        thread_id=thread_id,
        run_id="run-1",
        state={},
        messages=[UserMessage(id="user-1", content="run the tool")],
        tools=[],
        context=[],
        forwarded_props={},
    )
    events = [event async for event in agent.run(input_data)]
    snapshots = [e for e in events if e.type == EventType.MESSAGES_SNAPSHOT]
    assert snapshots
    tool_messages = [m for m in snapshots[-1].messages if m.role == "tool"]
    assert tool_messages
    return tool_messages[-1]


async def test_failed_tool_result_is_marked_error_in_snapshot():
    message = await _last_snapshot_tool_message(
        {
            "toolUseId": "backend-1",
            "status": "error",
            "content": [{"text": "412: the file exists"}],
        }
    )
    assert message.error == "412: the file exists"


async def test_successful_tool_result_has_no_error():
    message = await _last_snapshot_tool_message(
        {
            "toolUseId": "backend-1",
            "status": "success",
            "content": [{"text": "42"}],
        }
    )
    assert message.error is None
