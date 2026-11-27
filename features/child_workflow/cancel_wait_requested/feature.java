package child_workflow.cancel_wait_requested;

import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.enums.v1.EventType;
import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.common.WorkflowExecutionHistory;
import io.temporal.failure.CanceledFailure;
import io.temporal.failure.ChildWorkflowFailure;
import io.temporal.sdkfeatures.Feature;
import io.temporal.sdkfeatures.Run;
import io.temporal.sdkfeatures.Runner;
import io.temporal.worker.Worker;
import io.temporal.workflow.Async;
import io.temporal.workflow.CancellationScope;
import io.temporal.workflow.ChildWorkflowCancellationType;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Assertions;

@WorkflowInterface
public interface feature extends Feature {
  @WorkflowMethod
  String workflow();

  @SignalMethod
  void cancelChild();

  @SignalMethod
  void finish();

  @QueryMethod
  boolean acknowledged();

  @WorkflowInterface
  interface ChildWorkflow {
    @WorkflowMethod
    String workflow();

    @SignalMethod
    void release();
  }

  class ChildImpl implements ChildWorkflow {
    private boolean released;

    @Override
    public String workflow() {
      Workflow.newDetachedCancellationScope(() -> Workflow.await(() -> released)).run();
      CancellationScope.throwCanceled();
      return "unreachable";
    }

    @Override
    public void release() {
      released = true;
    }
  }

  class Impl implements feature {
    private boolean cancelRequested;
    private boolean finishRequested;
    private boolean cancelAcknowledged;

    @Override
    public void prepareWorker(Worker worker) {
      worker.registerWorkflowImplementationTypes(ChildImpl.class);
    }

    @Override
    public String workflow() {
      String childId = Workflow.getInfo().getWorkflowId() + "-child";
      var child =
          Workflow.newChildWorkflowStub(
              ChildWorkflow.class,
              ChildWorkflowOptions.newBuilder()
                  .setWorkflowId(childId)
                  .setCancellationType(ChildWorkflowCancellationType.WAIT_CANCELLATION_REQUESTED)
                  .setParentClosePolicy(ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                  .build());
      var result = new AtomicReference<Promise<String>>();
      CancellationScope scope =
          Workflow.newCancellationScope(() -> result.set(Async.function(child::workflow)));
      scope.run();
      Workflow.getWorkflowExecution(child).get();
      Workflow.await(() -> cancelRequested);
      scope.cancel();
      try {
        result.get().get();
        throw new IllegalStateException("child completed instead of cancelling");
      } catch (CanceledFailure expected) {
        // The child promise resolves when the server acknowledges the request.
      } catch (ChildWorkflowFailure failure) {
        if (!(failure.getCause() instanceof CanceledFailure)) {
          throw failure;
        }
      }
      cancelAcknowledged = true;
      Workflow.await(() -> finishRequested);
      return "cancel-acknowledged";
    }

    @Override
    public void cancelChild() {
      cancelRequested = true;
    }

    @Override
    public void finish() {
      finishRequested = true;
    }

    @Override
    public boolean acknowledged() {
      return cancelAcknowledged;
    }

    @Override
    public Run execute(Runner runner) throws Exception {
      Run run = runner.executeSingleParameterlessWorkflow();
      runner.waitForEvent(
          run, e -> e.hasChildWorkflowExecutionStartedEventAttributes(), Duration.ofSeconds(10));
      String childId = run.execution.getWorkflowId() + "-child";
      Run childHistory =
          new Run(null, WorkflowExecution.newBuilder().setWorkflowId(childId).build());
      runner.waitForEvent(
          childHistory, e -> e.hasWorkflowTaskCompletedEventAttributes(), Duration.ofSeconds(10));
      var parent = runner.client.newWorkflowStub(feature.class, run.execution.getWorkflowId());
      parent.cancelChild();
      runner.waitForEvent(
          run,
          e -> e.hasExternalWorkflowExecutionCancelRequestedEventAttributes(),
          Duration.ofSeconds(10));
      runner.retry(parent::acknowledged, 100, Duration.ofMillis(100));
      Assertions.assertEquals(
          1,
          runner.getWorkflowHistory(run).getEventsList().stream()
              .filter(e -> e.hasExternalWorkflowExecutionCancelRequestedEventAttributes())
              .count());
      var childRun = runner.client.newUntypedWorkflowStub(childId);
      Assertions.assertEquals(
          io.temporal.api.enums.v1.WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING,
          childRun.describe().getStatus());
      runner.getWorkerFactory().shutdown();
      runner.getWorkerFactory().awaitTermination(5, TimeUnit.SECONDS);
      runner.restartWorker();
      runner.retry(parent::acknowledged, 100, Duration.ofMillis(100));
      childRun.signal("release");
      var childFailure =
          Assertions.assertThrows(
              io.temporal.client.WorkflowFailedException.class,
              () -> childRun.getResult(String.class));
      Assertions.assertInstanceOf(CanceledFailure.class, childFailure.getCause());
      parent.finish();
      return run;
    }

    @Override
    public void checkResult(Runner runner, Run run) throws Exception {
      Assertions.assertEquals("cancel-acknowledged", runner.waitForRunResult(run, String.class));
    }

    @Override
    public void checkHistory(Runner runner, Run run) throws Exception {
      runner.checkCurrentAndPastHistories(run);
      var events = runner.getWorkflowHistory(run).getEventsList();
      Assertions.assertEquals(
          1,
          events.stream()
              .filter(
                  e ->
                      e.getEventType()
                          == EventType
                              .EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED)
              .count());
      Assertions.assertEquals(
          1,
          events.stream()
              .filter(
                  e ->
                      e.getEventType()
                          == EventType.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
              .count());
      var childRun =
          new Run(
              null,
              WorkflowExecution.newBuilder()
                  .setWorkflowId(run.execution.getWorkflowId() + "-child")
                  .build());
      var childHistory = runner.getWorkflowHistory(childRun);
      Assertions.assertEquals(
          1,
          childHistory.getEventsList().stream()
              .filter(
                  e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED)
              .count());
      Assertions.assertEquals(
          1,
          childHistory.getEventsList().stream()
              .filter(e -> e.getEventType() == EventType.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED)
              .count());
      runner.getWorker().replayWorkflowExecution(new WorkflowExecutionHistory(childHistory));
    }
  }
}
