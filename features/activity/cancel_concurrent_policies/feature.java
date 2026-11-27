package activity.cancel_concurrent_policies;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.temporal.activity.Activity;
import io.temporal.activity.ActivityCancellationType;
import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import io.temporal.client.ActivityCanceledException;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.failure.CanceledFailure;
import io.temporal.sdkfeatures.Feature;
import io.temporal.sdkfeatures.Run;
import io.temporal.sdkfeatures.Runner;
import io.temporal.sdkfeatures.SimpleWorkflow;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@ActivityInterface
public interface feature extends Feature, SimpleWorkflow {
  @SignalMethod
  void cancelAll();

  @ActivityMethod
  String cancellable(String kind);

  class Impl implements feature {
    private static final AtomicInteger STARTED = new AtomicInteger();
    private static final AtomicInteger CANCELLATION_SEEN = new AtomicInteger();
    private static CountDownLatch releaseTry = new CountDownLatch(1);
    private static CountDownLatch releaseWait = new CountDownLatch(1);
    private boolean cancelAll;

    @Override
    public void workflow() {
      var tryActivities = activities(feature.class, builder -> builder
          .setScheduleToCloseTimeout(Duration.ofMinutes(1))
          .setHeartbeatTimeout(Duration.ofSeconds(5))
          .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(1).build())
          .setCancellationType(ActivityCancellationType.TRY_CANCEL));
      var waitActivities = activities(feature.class, builder -> builder
          .setScheduleToCloseTimeout(Duration.ofMinutes(1))
          .setHeartbeatTimeout(Duration.ofSeconds(5))
          .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(1).build())
          .setCancellationType(ActivityCancellationType.WAIT_CANCELLATION_COMPLETED));

      var immediate = new AtomicReference<Promise<String>>();
      var success = new AtomicReference<Promise<String>>();
      var cancelled = new AtomicReference<Promise<String>>();
      var tryScope = Workflow.newCancellationScope(() ->
          immediate.set(Async.function(tryActivities::cancellable, "try")));
      var successScope = Workflow.newCancellationScope(() ->
          success.set(Async.function(waitActivities::cancellable, "success")));
      var cancelScope = Workflow.newCancellationScope(() ->
          cancelled.set(Async.function(waitActivities::cancellable, "cancel")));
      tryScope.run();
      successScope.run();
      cancelScope.run();

      Workflow.await(() -> cancelAll);
      tryScope.cancel();
      successScope.cancel();
      cancelScope.cancel();
      expectCanceled(immediate.get());
      if (success.get().isCompleted() || cancelled.get().isCompleted()) {
        throw ApplicationFailure.newFailure("wait-mode Activity resolved before its worker returned", "EarlyResult");
      }
      if (!"success-result".equals(success.get().get())) {
        throw ApplicationFailure.newFailure("wait-mode success reached the wrong future", "WrongResult");
      }
      expectCanceled(cancelled.get());
    }

    private static void expectCanceled(Promise<?> result) {
      try {
        result.get();
        throw ApplicationFailure.newFailure("Activity should resolve as cancelled", "NotCanceled");
      } catch (ActivityFailure e) {
        if (!(e.getCause() instanceof CanceledFailure)) throw e;
      } catch (CanceledFailure expected) {
      }
    }

    @Override
    public void cancelAll() {
      cancelAll = true;
    }

    @Override
    public Run execute(Runner runner) throws Exception {
      STARTED.set(0);
      CANCELLATION_SEEN.set(0);
      releaseTry = new CountDownLatch(1);
      releaseWait = new CountDownLatch(1);
      var run = feature.super.execute(runner);
      waitUntil(() -> STARTED.get() == 3);
      runner.client.newWorkflowStub(feature.class, run.execution.getWorkflowId()).cancelAll();
      waitUntil(() -> CANCELLATION_SEEN.get() == 3);
      releaseTry.countDown();
      runner.waitForEvent(run, e -> e.hasActivityTaskCompletedEventAttributes(), Duration.ofSeconds(20));
      releaseWait.countDown();
      return run;
    }

    private static void waitUntil(java.util.function.BooleanSupplier ready) throws InterruptedException {
      long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
      while (!ready.getAsBoolean()) {
        if (System.nanoTime() > deadline) throw new IllegalStateException("Concurrent Activity cancellation did not progress");
        Thread.sleep(20);
      }
    }

    @Override
    public void checkResult(Runner runner, Run run) throws Exception {
      runner.waitForRunResult(run);
      var events = runner.getWorkflowHistory(run).getEventsList();
      var scheduled = new java.util.HashSet<Long>();
      var requests = new java.util.ArrayList<Long>();
      for (var event : events) {
        if (event.hasActivityTaskScheduledEventAttributes()) scheduled.add(event.getEventId());
        if (event.hasActivityTaskCancelRequestedEventAttributes()) {
          requests.add(event.getActivityTaskCancelRequestedEventAttributes().getScheduledEventId());
        }
      }
      assertEquals(3, scheduled.size());
      assertEquals(3, requests.size());
      assertTrue(scheduled.containsAll(requests));
      assertEquals(2, events.stream().filter(e -> e.hasActivityTaskCompletedEventAttributes()).count());
      assertEquals(1, events.stream().filter(e -> e.hasActivityTaskCanceledEventAttributes()).count());
    }

    @Override
    public String cancellable(String kind) {
      STARTED.incrementAndGet();
      while (true) {
        try {
          Thread.sleep(100);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw Activity.wrap(e);
        }
        try {
          Activity.getExecutionContext().heartbeat(null);
        } catch (ActivityCanceledException e) {
          CANCELLATION_SEEN.incrementAndGet();
          try {
            if (!(kind.equals("try") ? releaseTry : releaseWait).await(20, TimeUnit.SECONDS)) {
              throw new IllegalStateException("Release timed out");
            }
          } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw Activity.wrap(interrupted);
          }
          if (kind.equals("cancel")) throw e;
          return kind + "-result";
        }
      }
    }
  }
}
