import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHandle
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

from harness.python.feature import Runner, register_feature


started = 0
cancellation_seen = 0
all_started = asyncio.Event()
all_cancelled = asyncio.Event()
release_try = asyncio.Event()
release_wait = asyncio.Event()


@activity.defn
async def cancellable(kind: str) -> str:
    global started, cancellation_seen
    started += 1
    if started == 3:
        all_started.set()
    try:
        while True:
            await asyncio.sleep(0.1)
            activity.heartbeat()
    except asyncio.CancelledError:
        cancellation_seen += 1
        if cancellation_seen == 3:
            all_cancelled.set()
        await (release_try if kind == "try" else release_wait).wait()
        if kind == "cancel":
            raise
        return f"{kind}-result"


@workflow.defn
class Workflow:
    def __init__(self) -> None:
        self.cancel_all = False

    @workflow.run
    async def run(self) -> None:
        immediate = workflow.start_activity(
            cancellable, "try",
            cancellation_type=workflow.ActivityCancellationType.TRY_CANCEL,
            schedule_to_close_timeout=timedelta(minutes=1),
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        success = workflow.start_activity(
            cancellable, "success",
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            schedule_to_close_timeout=timedelta(minutes=1),
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        cancelled = workflow.start_activity(
            cancellable, "cancel",
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            schedule_to_close_timeout=timedelta(minutes=1),
            heartbeat_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        await workflow.wait_condition(lambda: self.cancel_all)
        immediate.cancel()
        success.cancel()
        cancelled.cancel()
        await expect_cancelled(immediate)
        if success.done() or cancelled.done():
            raise ApplicationError("wait-mode Activity resolved before its worker returned")
        if await success != "success-result":
            raise ApplicationError("wait-mode success reached the wrong future")
        await expect_cancelled(cancelled)

    @workflow.signal
    def cancel(self) -> None:
        self.cancel_all = True


async def expect_cancelled(handle) -> None:
    try:
        await handle
        raise ApplicationError("Activity should have resolved as cancelled")
    except ActivityError as err:
        if not isinstance(err.cause, CancelledError):
            raise
    except asyncio.CancelledError:
        pass


async def start(runner: Runner) -> WorkflowHandle:
    global started, cancellation_seen
    started = cancellation_seen = 0
    all_started.clear()
    all_cancelled.clear()
    release_try.clear()
    release_wait.clear()
    handle = await runner.start_parameterless_workflow(Workflow)
    await asyncio.wait_for(all_started.wait(), timeout=20)
    await handle.signal(Workflow.cancel)
    await asyncio.wait_for(all_cancelled.wait(), timeout=20)
    release_try.set()
    await runner.wait_for_event(
        handle,
        lambda event: event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED,
    )
    release_wait.set()
    return handle


async def check_result(runner: Runner, handle: WorkflowHandle) -> None:
    await handle.result()
    events = [event async for event in handle.fetch_history_events()]
    scheduled = {
        event.event_id for event in events
        if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED
    }
    requests = [
        event.activity_task_cancel_requested_event_attributes.scheduled_event_id
        for event in events
        if event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED
    ]
    assert len(scheduled) == 3
    assert len(requests) == 3 and set(requests) == scheduled, requests
    assert sum(event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_COMPLETED for event in events) == 2
    assert sum(event.event_type == EventType.EVENT_TYPE_ACTIVITY_TASK_CANCELED for event in events) == 1


register_feature(
    workflows=[Workflow],
    activities=[cancellable],
    start=start,
    check_result=check_result,
)
