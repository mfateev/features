package cancel_failing

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/temporalio/features/harness/go/harness"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

var localAttempts atomic.Int32
var persistentAttempts atomic.Int32

var Feature = harness.Feature{
	Workflows:  Workflow,
	Activities: []interface{}{FailingLocalActivity, ControlLocalActivity},
	StartWorkflowOptionsMutator: func(opts *client.StartWorkflowOptions) {
		// The persistent retry interval is longer than this task timeout.
		opts.WorkflowTaskTimeout = 2 * time.Second
	},
	Execute: func(ctx context.Context, runner *harness.Runner) (client.WorkflowRun, error) {
		localAttempts.Store(0)
		persistentAttempts.Store(0)
		run, err := runner.ExecuteDefault(ctx)
		if err != nil {
			return nil, err
		}
		_, err = runner.WaitForEvent(ctx, run, func(event *historypb.HistoryEvent) bool {
			return event.GetTimerStartedEventAttributes() != nil
		}, 20*time.Second)
		if err != nil {
			return nil, err
		}
		return run, runner.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), "cancel-persistent", "go")
	},
	CheckResult: CheckResult,
}

func Workflow(ctx workflow.Context) error {
	localCtx, cancelLocal := workflow.WithCancel(workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
		StartToCloseTimeout:    5 * time.Second,
		ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 1, MaximumAttempts: 3},
	}))
	local := workflow.ExecuteLocalActivity(localCtx, FailingLocalActivity, "local")
	controlCtx := workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	if err := workflow.ExecuteLocalActivity(controlCtx, ControlLocalActivity).Get(ctx, nil); err != nil {
		return err
	}
	cancelLocal()
	if err := local.Get(ctx, nil); !temporal.IsCanceledError(err) {
		return errors.New("local backoff did not resolve as cancellation")
	}

	persistentCtx, cancelPersistent := workflow.WithCancel(workflow.WithLocalActivityOptions(ctx, workflow.LocalActivityOptions{
		StartToCloseTimeout:    5 * time.Second,
		ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{InitialInterval: 5 * time.Second, BackoffCoefficient: 1, MaximumAttempts: 3},
	}))
	persistent := workflow.ExecuteLocalActivity(persistentCtx, FailingLocalActivity, "persistent")
	var ignored string
	workflow.GetSignalChannel(ctx, "cancel-persistent").Receive(ctx, &ignored)
	cancelPersistent()
	if err := persistent.Get(ctx, nil); !temporal.IsCanceledError(err) {
		return errors.New("persistent backoff did not resolve as cancellation")
	}
	return nil
}

func FailingLocalActivity(_ context.Context, mode string) error {
	if mode == "local" {
		localAttempts.Add(1)
	} else {
		persistentAttempts.Add(1)
	}
	return temporal.NewApplicationError("retryable failure", "Retryable")
}

func ControlLocalActivity(_ context.Context) error {
	deadline := time.After(3 * time.Second)
	for localAttempts.Load() == 0 {
		select {
		case <-deadline:
			return errors.New("first local attempt did not run")
		case <-time.After(10 * time.Millisecond):
		}
	}
	time.Sleep(250 * time.Millisecond)
	return nil
}

func CheckResult(ctx context.Context, runner *harness.Runner, run client.WorkflowRun) error {
	if err := run.Get(ctx, nil); err != nil {
		return err
	}
	if localAttempts.Load() != 1 || persistentAttempts.Load() != 1 {
		return errors.New("a cancelled local activity retried")
	}
	history := runner.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false,
		enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	markers, timerCanceled := 0, 0
	for history.HasNext() {
		event, err := history.Next()
		if err != nil {
			return err
		}
		if event.GetMarkerRecordedEventAttributes().GetMarkerName() == "LocalActivity" {
			markers++
		}
		if event.GetTimerCanceledEventAttributes() != nil {
			timerCanceled++
		}
	}
	if markers < 2 || timerCanceled != 1 {
		return errors.New("expected local Activity cancellation markers and one canceled backoff timer")
	}
	return nil
}
