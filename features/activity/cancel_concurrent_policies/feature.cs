namespace activity.cancel_concurrent_policies;

using Temporalio.Activities;
using Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Features.Harness;
using Temporalio.Worker;
using Temporalio.Workflows;
using Xunit;

class Feature : IFeature
{
    private static int started;
    private static int cancellationSeen;
    private static TaskCompletionSource releaseTry = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static TaskCompletionSource releaseWait = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void ConfigureWorker(Runner runner, TemporalWorkerOptions options) =>
        options.AddWorkflow<MyWorkflow>().AddAllActivities(new MyActivities());

    [Workflow]
    class MyWorkflow
    {
        private bool cancelAll;

        [WorkflowRun]
        public async Task RunAsync()
        {
            using var tryCancel = new CancellationTokenSource();
            using var successCancel = new CancellationTokenSource();
            using var cancelledCancel = new CancellationTokenSource();
            var immediate = Workflow.ExecuteActivityAsync(
                (MyActivities act) => act.CancellableAsync("try"), Options(ActivityCancellationType.TryCancel, tryCancel.Token));
            var success = Workflow.ExecuteActivityAsync(
                (MyActivities act) => act.CancellableAsync("success"),
                Options(ActivityCancellationType.WaitCancellationCompleted, successCancel.Token));
            var cancelled = Workflow.ExecuteActivityAsync(
                (MyActivities act) => act.CancellableAsync("cancel"),
                Options(ActivityCancellationType.WaitCancellationCompleted, cancelledCancel.Token));

            await Workflow.WaitConditionAsync(() => cancelAll);
            tryCancel.Cancel();
            successCancel.Cancel();
            cancelledCancel.Cancel();
            await ExpectCanceledAsync(immediate);
            if (success.IsCompleted || cancelled.IsCompleted)
            {
                throw new ApplicationFailureException("wait-mode Activity resolved before its worker returned");
            }
            if (await success != "success-result")
            {
                throw new ApplicationFailureException("wait-mode success reached the wrong future");
            }
            await ExpectCanceledAsync(cancelled);
        }

        private static ActivityOptions Options(ActivityCancellationType cancellationType, CancellationToken token) => new()
        {
            ScheduleToCloseTimeout = TimeSpan.FromMinutes(1),
            HeartbeatTimeout = TimeSpan.FromSeconds(5),
            RetryPolicy = new() { MaximumAttempts = 1 },
            CancellationType = cancellationType,
            CancellationToken = token,
        };

        private static async Task ExpectCanceledAsync(Task task)
        {
            try
            {
                await task;
                throw new ApplicationFailureException("Activity should have resolved as cancelled");
            }
            catch (ActivityFailureException e) when (e.InnerException is CanceledFailureException)
            {
            }
            catch (CanceledFailureException)
            {
            }
            catch (OperationCanceledException)
            {
            }
        }

        [WorkflowSignal]
        public Task CancelAllAsync()
        {
            cancelAll = true;
            return Task.CompletedTask;
        }
    }

    class MyActivities
    {
        [Activity]
        public async Task<string> CancellableAsync(string kind)
        {
            Interlocked.Increment(ref started);
            var token = ActivityExecutionContext.Current.CancellationToken;
            try
            {
                while (true)
                {
                    await Task.Delay(100, token);
                    ActivityExecutionContext.Current.Heartbeat();
                }
            }
            catch (OperationCanceledException)
            {
                Interlocked.Increment(ref cancellationSeen);
                await (kind == "try" ? releaseTry.Task : releaseWait.Task);
                if (kind == "cancel") token.ThrowIfCancellationRequested();
                return kind + "-result";
            }
        }
    }

    private static async Task WaitUntilAsync(Func<bool> ready)
    {
        var deadline = DateTime.UtcNow.AddSeconds(20);
        while (!ready())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Concurrent Activity cancellation did not progress");
            await Task.Delay(20);
        }
    }

    public async Task<WorkflowHandle?> ExecuteAsync(Runner runner)
    {
        Interlocked.Exchange(ref started, 0);
        Interlocked.Exchange(ref cancellationSeen, 0);
        releaseTry = new(TaskCreationOptions.RunContinuationsAsynchronously);
        releaseWait = new(TaskCreationOptions.RunContinuationsAsynchronously);
        var handle = await runner.Client.StartWorkflowAsync(
            (MyWorkflow wf) => wf.RunAsync(), runner.NewWorkflowOptions());
        await WaitUntilAsync(() => Volatile.Read(ref started) == 3);
        await handle.SignalAsync((MyWorkflow wf) => wf.CancelAllAsync());
        await WaitUntilAsync(() => Volatile.Read(ref cancellationSeen) == 3);
        releaseTry.SetResult();
        await runner.WaitForEventAsync(handle, e => e.EventType == EventType.ActivityTaskCompleted);
        releaseWait.SetResult();
        return handle;
    }

    public async Task CheckResultAsync(Runner runner, WorkflowHandle handle) => await handle.GetResultAsync();

    public async Task CheckHistoryAsync(Runner runner, WorkflowHandle handle)
    {
        await runner.CheckCurrentHistoryAsync(handle);
        var events = (await handle.FetchHistoryAsync()).Events;
        var scheduled = events.Where(e => e.EventType == EventType.ActivityTaskScheduled).Select(e => e.EventId).ToHashSet();
        var requests = events.Where(e => e.EventType == EventType.ActivityTaskCancelRequested)
            .Select(e => e.ActivityTaskCancelRequestedEventAttributes.ScheduledEventId).ToList();
        Assert.Equal(3, scheduled.Count);
        Assert.Equal(3, requests.Count);
        Assert.True(scheduled.SetEquals(requests));
        Assert.Equal(2, events.Count(e => e.EventType == EventType.ActivityTaskCompleted));
        Assert.Single(events.Where(e => e.EventType == EventType.ActivityTaskCanceled));
    }
}
