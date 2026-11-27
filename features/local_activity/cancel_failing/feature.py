import asyncio
from datetime import timedelta

from temporalio import activity, workflow
from temporalio.api.enums.v1 import EventType
from temporalio.client import WorkflowHandle
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

from harness.python.feature import Runner, register_feature


first_attempt = asyncio.Event()
attempts = {"local": 0, "persistent": 0}


@activity.defn
async def failing(mode: str) -> None:
    attempts[mode] += 1
    if mode == "local":
        first_attempt.set()
    raise ApplicationError("retryable failure")


@activity.defn
async def control() -> None:
    await asyncio.wait_for(first_attempt.wait(), timeout=3)
    await asyncio.sleep(0.25)


@workflow.defn
class BackoffCancellation:
    def __init__(self) -> None:
        self.cancel_persistent_requested = False

    @workflow.run
    async def run(self) -> None:
        local = workflow.start_local_activity(
            failing,
            "local",
            start_to_close_timeout=timedelta(seconds=5),
            schedule_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=3),
            local_retry_threshold=timedelta(seconds=10),
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
        await workflow.execute_local_activity(
            control,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        local.cancel()
        await expect_cancelled(local)

        persistent = workflow.start_local_activity(
            failing,
            "persistent",
            start_to_close_timeout=timedelta(seconds=5),
            schedule_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(initial_interval=timedelta(seconds=5), maximum_attempts=3),
            local_retry_threshold=timedelta(seconds=1),
            cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
        )
        await workflow.wait_condition(lambda: self.cancel_persistent_requested)
        persistent.cancel()
        await expect_cancelled(persistent)

    @workflow.signal
    def cancel_persistent(self) -> None:
        self.cancel_persistent_requested = True


async def expect_cancelled(handle) -> None:
    try:
        await handle
        raise AssertionError("local Activity completed after cancellation")
    except asyncio.CancelledError:
        pass
    except ActivityError as err:
        if not isinstance(err.cause, CancelledError):
            raise


async def start(runner: Runner) -> WorkflowHandle:
    first_attempt.clear()
    attempts["local"] = attempts["persistent"] = 0
    return await runner.start_parameterless_workflow(BackoffCancellation)


async def check_result(runner: Runner, handle: WorkflowHandle) -> None:
    await runner.wait_for_event(
        handle, lambda event: event.event_type == EventType.EVENT_TYPE_TIMER_STARTED
    )
    await handle.signal(BackoffCancellation.cancel_persistent)
    await handle.result()
    assert attempts == {"local": 1, "persistent": 1}, attempts
    events = [event async for event in handle.fetch_history_events()]
    markers = sum(
        event.marker_recorded_event_attributes.marker_name == "core_local_activity"
        for event in events
        if event.HasField("marker_recorded_event_attributes")
    )
    assert markers >= 2, markers
    assert sum(event.event_type == EventType.EVENT_TYPE_TIMER_CANCELED for event in events) == 1


register_feature(
    workflows=[BackoffCancellation],
    activities=[failing, control],
    start=start,
    check_result=check_result,
)
