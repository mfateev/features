import * as assert from 'assert';
import { WorkflowFailedError } from '@temporalio/client';
import { CancelledFailure, ChildWorkflowFailure } from '@temporalio/common';
import { Feature, retry, waitForEvent } from '@temporalio/harness';
import * as wf from '@temporalio/workflow';

const cancelChild = wf.defineSignal('cancelChild');
const finish = wf.defineSignal('finish');
const release = wf.defineSignal('release');
const acknowledged = wf.defineQuery<boolean>('acknowledged');

export async function workflow(): Promise<string> {
  let cancelRequested = false;
  let finishRequested = false;
  let cancelAcknowledged = false;
  wf.setHandler(cancelChild, () => {
    cancelRequested = true;
  });
  wf.setHandler(finish, () => {
    finishRequested = true;
  });
  wf.setHandler(acknowledged, () => cancelAcknowledged);

  const scope = new wf.CancellationScope();
  await scope.run(async () => {
    const child = await wf.startChild(childWorkflow, {
      workflowId: `${wf.workflowInfo().workflowId}-child`,
      cancellationType: wf.ChildWorkflowCancellationType.WAIT_CANCELLATION_REQUESTED,
      parentClosePolicy: wf.ParentClosePolicy.ABANDON,
    });
    await wf.condition(() => cancelRequested);
    scope.cancel();
    try {
      await child.result();
      throw new Error('child completed instead of cancelling');
    } catch (error) {
      if (
        !(error instanceof CancelledFailure) &&
        !(error instanceof ChildWorkflowFailure && error.cause instanceof CancelledFailure)
      ) {
        throw error;
      }
    }
  });
  cancelAcknowledged = true;
  await wf.condition(() => finishRequested);
  return 'cancel-acknowledged';
}

export async function childWorkflow(): Promise<string> {
  let released = false;
  wf.setHandler(release, () => {
    released = true;
  });
  await wf.CancellationScope.nonCancellable(async () => {
    await wf.condition(() => released);
  });
  throw new CancelledFailure('child acknowledged cancellation');
}

export const feature = new Feature({
  workflow,
  alternateRun: async (runner) => {
    const parent = await runner.executeSingleParameterlessWorkflow();
    await waitForEvent(
      () => runner.getHistoryEvents(parent),
      (e) => !!e.childWorkflowExecutionStartedEventAttributes,
    );
    const child = runner.client.workflow.getHandle(`${parent.workflowId}-child`);
    await waitForEvent(
      () => runner.getHistoryEvents(child),
      (e) => !!e.workflowTaskCompletedEventAttributes,
    );
    await parent.signal(cancelChild);
    await waitForEvent(
      () => runner.getHistoryEvents(parent),
      (e) => !!e.externalWorkflowExecutionCancelRequestedEventAttributes,
    );
    if (!(await retry(() => parent.query(acknowledged), 100, 100))) {
      throw new Error(
        `cancellation acknowledgement not observed: parent=${(await runner.getHistoryEvents(parent)).map((e) => e.eventType)}, child=${(await runner.getHistoryEvents(child)).map((e) => e.eventType)}`,
      );
    }
    assert.equal(
      (await runner.getHistoryEvents(parent)).filter((e) => !!e.externalWorkflowExecutionCancelRequestedEventAttributes)
        .length,
      1,
    );
    assert.equal((await child.describe()).status.name, 'RUNNING');

    runner.worker.shutdown();
    await runner.workerRunPromise;
    await runner.restartWorker();
    assert.equal(await parent.query(acknowledged), true);
    await child.signal(release);
    await assert.rejects(
      child.result(),
      (error: unknown) => error instanceof WorkflowFailedError && error.cause instanceof CancelledFailure,
    );
    await parent.signal(finish);
    await runner.checkWorkflowResults(parent);
  },
  checkResult: async (_, parent) => {
    assert.equal(await parent.result(), 'cancel-acknowledged');
  },
  checkHistory: async (runner, parent) => {
    const parentEvents = await runner.getHistoryEvents(parent);
    const childEvents = await runner.getHistoryEvents(runner.client.workflow.getHandle(`${parent.workflowId}-child`));
    assert.equal(
      parentEvents.filter((e) => !!e.requestCancelExternalWorkflowExecutionInitiatedEventAttributes).length,
      1,
    );
    assert.equal(parentEvents.filter((e) => !!e.externalWorkflowExecutionCancelRequestedEventAttributes).length, 1);
    assert.equal(childEvents.filter((e) => !!e.workflowExecutionCancelRequestedEventAttributes).length, 1);
    assert.equal(childEvents.filter((e) => !!e.workflowExecutionCanceledEventAttributes).length, 1);
  },
});
