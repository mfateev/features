import * as assert from 'assert';
import { Context } from '@temporalio/activity';
import { ActivityFailure, ApplicationFailure, CancelledFailure } from '@temporalio/common';
import { Feature, waitForEvent } from '@temporalio/harness';
import * as wf from '@temporalio/workflow';

const cancelAll = wf.defineSignal('cancel-all');

const tryActivities = wf.proxyActivities<typeof activitiesImpl>({
  scheduleToCloseTimeout: '1m', heartbeatTimeout: '5s', retry: { maximumAttempts: 1 },
  cancellationType: wf.ActivityCancellationType.TRY_CANCEL,
});
const waitActivities = wf.proxyActivities<typeof activitiesImpl>({
  scheduleToCloseTimeout: '1m', heartbeatTimeout: '5s', retry: { maximumAttempts: 1 },
  cancellationType: wf.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
});

async function expectCancelled(promise: Promise<unknown>): Promise<void> {
  try {
    await promise;
    throw ApplicationFailure.nonRetryable('Activity should resolve as cancelled');
  } catch (error) {
    if (!(error instanceof CancelledFailure) &&
        !(error instanceof ActivityFailure && error.cause instanceof CancelledFailure)) {
      throw error;
    }
  }
}

export async function workflow(): Promise<void> {
  let cancelRequested = false;
  wf.setHandler(cancelAll, () => { cancelRequested = true; });
  const tryScope = new wf.CancellationScope();
  const immediate = tryScope.run(() => tryActivities.cancellable('try'));
  const successScope = new wf.CancellationScope();
  const success = successScope.run(() => waitActivities.cancellable('success'));
  const cancelScope = new wf.CancellationScope();
  const cancelled = cancelScope.run(() => waitActivities.cancellable('cancel'));
  let successSettled = false;
  let cancelSettled = false;
  success.then(() => { successSettled = true; }, () => { successSettled = true; });
  cancelled.then(() => { cancelSettled = true; }, () => { cancelSettled = true; });
  await wf.condition(() => cancelRequested);
  tryScope.cancel();
  successScope.cancel();
  cancelScope.cancel();
  await expectCancelled(immediate);
  if (successSettled) {
    throw ApplicationFailure.nonRetryable('wait-mode success resolved before its worker returned');
  }
  if (cancelSettled) {
    throw ApplicationFailure.nonRetryable('wait-mode cancellation resolved before its worker returned');
  }
  assert.equal(await success, 'success-result');
  await expectCancelled(cancelled);
}

let started = 0;
let cancellationSeen = 0;
let releaseTry: () => void = () => {};
let releaseWait: () => void = () => {};
let releaseTryPromise: Promise<void>;
let releaseWaitPromise: Promise<void>;

const activitiesImpl = {
  async cancellable(kind: string): Promise<string> {
    started++;
    try {
      while (true) {
        await Context.current().sleep(100);
        Context.current().heartbeat();
      }
    } catch (error) {
      if (!(error instanceof CancelledFailure)) throw error;
      cancellationSeen++;
      await (kind === 'try' ? releaseTryPromise : releaseWaitPromise);
      if (kind === 'cancel') throw error;
      return `${kind}-result`;
    }
  },
};

async function waitUntil(ready: () => boolean): Promise<void> {
  const deadline = Date.now() + 20_000;
  while (!ready()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for concurrent Activity cancellation');
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

export const feature = new Feature({
  workflow,
  activities: activitiesImpl,
  execute: async (runner) => {
    started = cancellationSeen = 0;
    releaseTryPromise = new Promise<void>((resolve) => { releaseTry = resolve; });
    releaseWaitPromise = new Promise<void>((resolve) => { releaseWait = resolve; });
    const handle = await runner.executeSingleParameterlessWorkflow();
    await waitUntil(() => started === 3);
    await handle.signal(cancelAll);
    await waitUntil(() => cancellationSeen === 3);
    releaseTry();
    await waitForEvent(
      () => runner.getHistoryEvents(handle),
      (event) => !!event.activityTaskCompletedEventAttributes,
    );
    releaseWait();
    return handle;
  },
  checkResult: async (runner, handle) => {
    await handle.result();
    const events = await runner.getHistoryEvents(handle);
    const scheduled = events.filter((event) => !!event.activityTaskScheduledEventAttributes)
      .map((event) => String(event.eventId));
    const requests = events.filter((event) => !!event.activityTaskCancelRequestedEventAttributes)
      .map((event) => String(event.activityTaskCancelRequestedEventAttributes!.scheduledEventId));
    assert.equal(scheduled.length, 3);
    assert.equal(requests.length, 3);
    assert.deepEqual(new Set(requests), new Set(scheduled));
    assert.equal(events.filter((event) => !!event.activityTaskCompletedEventAttributes).length, 2);
    assert.equal(events.filter((event) => !!event.activityTaskCanceledEventAttributes).length, 1);
  },
});
