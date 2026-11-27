import * as assert from 'assert';
import { ActivityFailure, ApplicationFailure, CancelledFailure } from '@temporalio/common';
import { Feature, waitForEvent } from '@temporalio/harness';
import * as wf from '@temporalio/workflow';

const cancelPersistent = wf.defineSignal('cancelPersistent');
const attempts = { local: 0, persistent: 0 };

const local = wf.proxyLocalActivities<typeof activitiesImpl>({
  startToCloseTimeout: '5s',
  scheduleToCloseTimeout: '30s',
  localRetryThreshold: '10s',
  retry: { initialInterval: '1s', backoffCoefficient: 1, maximumAttempts: 3 },
  cancellationType: wf.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
});
const persistent = wf.proxyLocalActivities<typeof activitiesImpl>({
  startToCloseTimeout: '5s',
  scheduleToCloseTimeout: '30s',
  localRetryThreshold: '1s',
  retry: { initialInterval: '5s', backoffCoefficient: 1, maximumAttempts: 3 },
  cancellationType: wf.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
});
const control = wf.proxyLocalActivities<typeof activitiesImpl>({
  startToCloseTimeout: '5s',
  retry: { maximumAttempts: 1 },
});

async function expectCancelled(promise: Promise<unknown>): Promise<void> {
  try {
    await promise;
    throw new ApplicationFailure('local Activity completed after cancellation', 'NotCancelled');
  } catch (error) {
    if (
      !(error instanceof CancelledFailure) &&
      !(error instanceof ActivityFailure && error.cause instanceof CancelledFailure)
    ) {
      throw error;
    }
  }
}

export async function workflow(): Promise<void> {
  const localScope = new wf.CancellationScope();
  const localResult = localScope.run(() => local.failing('local'));
  await control.control();
  localScope.cancel();
  await expectCancelled(localResult);

  let cancelPersistentRequested = false;
  wf.setHandler(cancelPersistent, () => {
    cancelPersistentRequested = true;
  });
  const persistentScope = new wf.CancellationScope();
  const persistentResult = persistentScope.run(() => persistent.failing('persistent'));
  await wf.condition(() => cancelPersistentRequested);
  persistentScope.cancel();
  await expectCancelled(persistentResult);
}

const activitiesImpl = {
  async failing(mode: 'local' | 'persistent'): Promise<void> {
    attempts[mode]++;
    throw ApplicationFailure.create({ message: 'retryable failure', type: 'Retryable' });
  },
  async control(): Promise<void> {
    const deadline = Date.now() + 3_000;
    while (attempts.local === 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    if (attempts.local === 0) throw new Error('first local attempt did not run');
    await new Promise((resolve) => setTimeout(resolve, 250));
  },
};

export const feature = new Feature({
  workflow,
  activities: activitiesImpl,
  execute: async (runner) => {
    attempts.local = attempts.persistent = 0;
    const handle = await runner.executeSingleParameterlessWorkflow();
    await waitForEvent(
      () => runner.getHistoryEvents(handle),
      (event) => !!event.timerStartedEventAttributes,
    );
    await handle.signal(cancelPersistent);
    return handle;
  },
  checkResult: async (runner, handle) => {
    await handle.result();
    assert.deepEqual(attempts, { local: 1, persistent: 1 });
    const events = await runner.getHistoryEvents(handle);
    assert.ok(events.filter((event) => event.markerRecordedEventAttributes?.markerName === 'core_local_activity').length >= 2);
    assert.equal(events.filter((event) => !!event.timerCanceledEventAttributes).length, 1);
  },
});
