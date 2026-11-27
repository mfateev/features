package cancel_concurrent_policies

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/temporalio/features/harness/go/harness"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

var started atomic.Int32
var cancellationSeen atomic.Int32
var releaseTry chan struct{}
var releaseWait chan struct{}

var Feature = harness.Feature{
	Workflows:  Workflow,
	Activities: Cancellable,
	Execute: func(ctx context.Context, runner *harness.Runner) (client.WorkflowRun, error) {
		started.Store(0)
		cancellationSeen.Store(0)
		releaseTry = make(chan struct{})
		releaseWait = make(chan struct{})
		run, err := runner.ExecuteDefault(ctx)
		if err != nil {
			return nil, err
		}
		if err := waitUntil(ctx, 20*time.Second, func() bool { return started.Load() == 3 }); err != nil {
			return nil, err
		}
		if err := runner.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "cancel-all", nil); err != nil {
			return nil, err
		}
		if err := waitUntil(ctx, 20*time.Second, func() bool { return cancellationSeen.Load() == 3 }); err != nil {
			return nil, err
		}
		close(releaseTry)
		if _, err := runner.WaitForEvent(ctx, run, func(event *historypb.HistoryEvent) bool {
			return event.GetActivityTaskCompletedEventAttributes() != nil
		}, 20*time.Second); err != nil {
			return nil, err
		}
		close(releaseWait)
		return run, nil
	},
	CheckResult: func(ctx context.Context, runner *harness.Runner, run client.WorkflowRun) error {
		if err := run.Get(ctx, nil); err != nil {
			return err
		}
		iter := runner.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false,
			enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		scheduled := map[int64]bool{}
		canceled := map[int64]int{}
		completed := map[int64]int{}
		cancelledOutcomes := map[int64]int{}
		for iter.HasNext() {
			event, err := iter.Next()
			if err != nil {
				return err
			}
			if event.GetActivityTaskScheduledEventAttributes() != nil {
				scheduled[event.GetEventId()] = true
			}
			if attrs := event.GetActivityTaskCancelRequestedEventAttributes(); attrs != nil {
				canceled[attrs.GetScheduledEventId()]++
			}
			if attrs := event.GetActivityTaskCompletedEventAttributes(); attrs != nil {
				completed[attrs.GetScheduledEventId()]++
			}
			if attrs := event.GetActivityTaskCanceledEventAttributes(); attrs != nil {
				cancelledOutcomes[attrs.GetScheduledEventId()]++
			}
		}
		if len(scheduled) != 3 || len(canceled) != 3 {
			return fmt.Errorf("expected three scheduled and three canceled Activities, got %d and %d", len(scheduled), len(canceled))
		}
		for id := range scheduled {
			if canceled[id] != 1 {
				return fmt.Errorf("Activity scheduled event %d has %d cancellation requests", id, canceled[id])
			}
		}
		if len(completed) != 2 || len(cancelledOutcomes) != 1 {
			return fmt.Errorf("expected two Activity successes and one cancellation, got %d and %d", len(completed), len(cancelledOutcomes))
		}
		return nil
	},
}

func Workflow(ctx workflow.Context) error {
	options := workflow.ActivityOptions{
		ScheduleToCloseTimeout: time.Minute,
		HeartbeatTimeout:       5 * time.Second,
		RetryPolicy:            harness.RetryDisabled,
	}
	tryCtx, cancelTry := workflow.WithCancel(workflow.WithActivityOptions(ctx, options))
	try := workflow.ExecuteActivity(tryCtx, Cancellable, "try")
	options.WaitForCancellation = true
	goodCtx, cancelGood := workflow.WithCancel(workflow.WithActivityOptions(ctx, options))
	good := workflow.ExecuteActivity(goodCtx, Cancellable, "success")
	badCtx, cancelBad := workflow.WithCancel(workflow.WithActivityOptions(ctx, options))
	bad := workflow.ExecuteActivity(badCtx, Cancellable, "cancel")

	var ignored any
	workflow.GetSignalChannel(ctx, "cancel-all").Receive(ctx, &ignored)
	cancelTry()
	cancelGood()
	cancelBad()
	if err := try.Get(ctx, nil); !temporal.IsCanceledError(err) {
		return fmt.Errorf("try-mode Activity should resolve immediately as canceled: %v", err)
	}
	if good.IsReady() || bad.IsReady() {
		return fmt.Errorf("wait-mode Activity resolved before its worker returned")
	}
	var result string
	if err := good.Get(ctx, &result); err != nil || result != "success-result" {
		return fmt.Errorf("wait-mode success was not routed correctly: %q, %v", result, err)
	}
	if err := bad.Get(ctx, nil); !temporal.IsCanceledError(err) {
		return fmt.Errorf("wait-mode cancellation was not routed correctly: %v", err)
	}
	return nil
}

func Cancellable(ctx context.Context, kind string) (string, error) {
	started.Add(1)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			cancellationSeen.Add(1)
			if kind == "try" {
				<-releaseTry
			} else {
				<-releaseWait
			}
			if kind == "cancel" {
				return "", ctx.Err()
			}
			return kind + "-result", nil
		case <-ticker.C:
			activity.RecordHeartbeat(ctx)
		}
	}
}

func waitUntil(ctx context.Context, timeout time.Duration, ready func() bool) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for concurrent Activity cancellation")
		case <-ticker.C:
		}
	}
	return nil
}
