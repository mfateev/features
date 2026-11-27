import asyncio

from temporalio import workflow
from temporalio.api.enums.v1 import EventType, WorkflowExecutionStatus
from temporalio.client import WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import CancelledError, ChildWorkflowError

from harness.python.feature import Runner, register_feature


@workflow.defn
class Parent:
    def __init__(self) -> None:
        self.cancel_requested = False
        self.finish_requested = False
        self.cancel_acknowledged = False

    @workflow.run
    async def run(self) -> str:
        child = await workflow.start_child_workflow(
            Child.run,
            id=f"{workflow.info().workflow_id}-child",
            cancellation_type=workflow.ChildWorkflowCancellationType.WAIT_CANCELLATION_REQUESTED,
            parent_close_policy=workflow.ParentClosePolicy.ABANDON,
        )
        await workflow.wait_condition(lambda: self.cancel_requested)
        child.cancel()
        try:
            await child
            raise AssertionError("child completed instead of cancelling")
        except asyncio.CancelledError:
            pass
        except ChildWorkflowError as err:
            if not isinstance(err.cause, CancelledError):
                raise
        self.cancel_acknowledged = True
        await workflow.wait_condition(lambda: self.finish_requested)
        return "cancel-acknowledged"

    @workflow.signal
    def cancel_child(self) -> None:
        self.cancel_requested = True

    @workflow.signal
    def finish(self) -> None:
        self.finish_requested = True

    @workflow.query
    def acknowledged(self) -> bool:
        return self.cancel_acknowledged


@workflow.defn
class Child:
    def __init__(self) -> None:
        self.released = False

    @workflow.run
    async def run(self) -> str:
        try:
            await workflow.wait_condition(lambda: self.released)
        except asyncio.CancelledError:
            await workflow.wait_condition(lambda: self.released)
        raise CancelledError("child acknowledged cancellation")

    @workflow.signal
    def release(self) -> None:
        self.released = True


async def start(runner: Runner) -> WorkflowHandle:
    return await runner.start_parameterless_workflow(Parent)


async def check_result(runner: Runner, handle: WorkflowHandle) -> None:
    await runner.wait_for_event(
        handle,
        lambda e: e.event_type == EventType.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED,
    )
    child = runner.client.get_workflow_handle(f"{handle.id}-child")
    await runner.wait_for_event(
        child,
        lambda e: e.event_type == EventType.EVENT_TYPE_WORKFLOW_TASK_COMPLETED,
    )
    await handle.signal(Parent.cancel_child)
    await runner.wait_for_event(
        handle,
        lambda e: (
            e.event_type
            == EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED
        ),
    )
    for _ in range(100):
        if await handle.query(Parent.acknowledged):
            break
        await asyncio.sleep(0.1)
    else:
        parent_types = [
            e.event_type
            for e in [event async for event in handle.fetch_history_events()]
        ]
        child_types = [
            e.event_type
            for e in [event async for event in child.fetch_history_events()]
        ]
        raise AssertionError(
            f"child cancellation acknowledgement not observed while child remains open: parent={parent_types}, child={child_types}"
        )

    assert (
        sum(
            e.event_type
            == EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED
            for e in [event async for event in handle.fetch_history_events()]
        )
        == 1
    )
    assert (
        await child.describe()
    ).status == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING
    await runner.stop_worker()
    runner.start_worker()
    assert await handle.query(Parent.acknowledged)
    await child.signal(Child.release)
    try:
        await child.result()
        raise AssertionError("child completed instead of cancelling")
    except WorkflowFailureError as err:
        assert isinstance(err.cause, CancelledError)
    await handle.signal(Parent.finish)
    assert await handle.result() == "cancel-acknowledged"

    parent_events = [e async for e in handle.fetch_history_events()]
    child_events = [e async for e in child.fetch_history_events()]
    for events, kind in [
        (
            parent_events,
            EventType.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED,
        ),
        (
            parent_events,
            EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED,
        ),
        (child_events, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED),
        (child_events, EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED),
    ]:
        assert sum(e.event_type == kind for e in events) == 1, f"expected one {kind}"


register_feature(workflows=[Parent, Child], start=start, check_result=check_result)
