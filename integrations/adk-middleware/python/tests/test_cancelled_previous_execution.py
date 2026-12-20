"""Regression test for a new run being killed by the previous run's cancellation.

When a run is cancelled (Stop) its task can still be unwinding while the next
message for the same thread arrives. ``_start_new_execution`` awaited that task
directly, so the ``CancelledError`` it re-raises escaped the ``except
Exception`` guard: the new run ended after RUN_STARTED with no RUN_FINISHED or
RUN_ERROR, and the client waited forever. See issue #3703.
"""

import asyncio
from unittest.mock import AsyncMock, patch

import pytest
from ag_ui.core import (
    EventType,
    RunAgentInput,
    RunFinishedEvent,
    RunStartedEvent,
    TextMessageContentEvent,
    UserMessage,
)

from ag_ui_adk import ADKAgent
from ag_ui_adk.execution_state import ExecutionState
from tests.constants import LIVE_TEST_MODEL

USER = "test_user"
APP = "test_agent"


@pytest.fixture
def adk_middleware():
    from google.adk.agents import LlmAgent

    agent = LlmAgent(
        name="test_agent",
        model=LIVE_TEST_MODEL,
        instruction="Test agent",
    )
    return ADKAgent(adk_agent=agent, user_id="test_user")


@pytest.fixture
def sample_input():
    return RunAgentInput(
        thread_id="thread_1",
        run_id="run_2",
        messages=[UserMessage(id="1", role="user", content="Hello again")],
        tools=[],
        context=[],
        state={},
        forwarded_props={},
    )


@pytest.mark.asyncio
async def test_new_run_survives_cancelled_previous_execution(
    adk_middleware, sample_input
):
    """A cancelled-but-unwinding previous run must not cancel the new run."""
    unwinding = asyncio.Event()

    async def previous_run():
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            unwinding.set()
            # Mimic a provider stream that takes a while to close after cancel.
            await asyncio.sleep(0.5)
            raise

    previous_task = asyncio.create_task(previous_run())
    await asyncio.sleep(0)  # let it start
    previous_task.cancel()
    await unwinding.wait()
    assert not previous_task.done()

    adk_middleware._active_executions[(sample_input.thread_id, USER, APP)] = (
        ExecutionState(
            task=previous_task,
            thread_id=sample_input.thread_id,
            event_queue=asyncio.Queue(),
        )
    )

    queue = asyncio.Queue()

    async def new_run():
        queue.put_nowait(
            TextMessageContentEvent(
                type=EventType.TEXT_MESSAGE_CONTENT,
                message_id="msg_1",
                delta="hi",
            )
        )
        queue.put_nowait(None)

    new_task = asyncio.create_task(new_run())
    new_execution = ExecutionState(
        task=new_task, thread_id=sample_input.thread_id, event_queue=queue
    )

    events = []
    cancelled = False
    with patch.object(
        adk_middleware,
        "_start_background_execution",
        new=AsyncMock(return_value=new_execution),
    ):
        try:
            async for event in adk_middleware._start_new_execution(sample_input):
                events.append(event)
                if len(events) > 10:
                    break
        except asyncio.CancelledError:
            cancelled = True

    try:
        await previous_task
    except asyncio.CancelledError:
        pass

    assert not cancelled, "the new run was cancelled by the previous run's cancellation"
    assert any(isinstance(e, RunStartedEvent) for e in events)
    assert any(
        isinstance(e, RunFinishedEvent) for e in events
    ), f"new run ended without a terminal event: {[type(e).__name__ for e in events]}"
