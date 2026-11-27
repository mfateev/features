namespace local_activity.cancel_failing;

using Temporalio.Activities;
using Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Common;
using Temporalio.Exceptions;
using Temporalio.Features.Harness;
using Temporalio.Worker;
using Temporalio.Workflows;
using Xunit;

class Feature : IFeature
{
    private static int localAttempts;
    private static int persistentAttempts;

    public void ConfigureWorker(Runner runner, TemporalWorkerOptions options) =>
        options.AddWorkflow<BackoffCancellation>().AddAllActivities(new LocalActivities());

    [Workflow]
    class BackoffCancellation
    {
        private bool cancelPersistent;

        [WorkflowRun]
        public async Task RunAsync()
        {
            using var localCancel = new CancellationTokenSource();
            var local = Workflow.ExecuteLocalActivityAsync(
                (LocalActivities activities) => activities.FailAsync("local"),
                Options(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(10), localCancel.Token));
            await Workflow.ExecuteLocalActivityAsync(
                (LocalActivities activities) => activities.ControlAsync(),
                new LocalActivityOptions
                {
                    StartToCloseTimeout = TimeSpan.FromSeconds(5),
                    RetryPolicy = new() { MaximumAttempts = 1 },
                });
            localCancel.Cancel();
            await ExpectCanceledAsync(local);

            using var persistentCancel = new CancellationTokenSource();
            var persistent = Workflow.ExecuteLocalActivityAsync(
                (LocalActivities activities) => activities.FailAsync("persistent"),
                Options(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(1), persistentCancel.Token));
            await Workflow.WaitConditionAsync(() => cancelPersistent);
            persistentCancel.Cancel();
            await ExpectCanceledAsync(persistent);
        }

        private static LocalActivityOptions Options(TimeSpan retry, TimeSpan threshold, CancellationToken token) =>
            new()
            {
                StartToCloseTimeout = TimeSpan.FromSeconds(5),
                ScheduleToCloseTimeout = TimeSpan.FromSeconds(30),
                RetryPolicy = new() { InitialInterval = retry, BackoffCoefficient = 1, MaximumAttempts = 3 },
                LocalRetryThreshold = threshold,
                CancellationType = ActivityCancellationType.WaitCancellationCompleted,
                CancellationToken = token,
            };

        private static async Task ExpectCanceledAsync(Task task)
        {
            try
            {
                await task;
                throw new ApplicationFailureException("local Activity completed after cancellation");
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
        public Task CancelPersistentAsync()
        {
            cancelPersistent = true;
            return Task.CompletedTask;
        }
    }

    class LocalActivities
    {
        [Activity]
        public Task FailAsync(string mode)
        {
            if (mode == "local")
            {
                Interlocked.Increment(ref localAttempts);
            }
            else
            {
                Interlocked.Increment(ref persistentAttempts);
            }
            throw new ApplicationFailureException("retryable failure");
        }

        [Activity]
        public async Task ControlAsync()
        {
            for (var i = 0; i < 300 && Volatile.Read(ref localAttempts) == 0; i++)
            {
                await Task.Delay(10);
            }
            if (Volatile.Read(ref localAttempts) == 0)
            {
                throw new InvalidOperationException("first local attempt did not run");
            }
            await Task.Delay(250);
        }
    }

    public async Task<WorkflowHandle?> ExecuteAsync(Runner runner)
    {
        Interlocked.Exchange(ref localAttempts, 0);
        Interlocked.Exchange(ref persistentAttempts, 0);
        var parent = await runner.Client.StartWorkflowAsync(
            (BackoffCancellation wf) => wf.RunAsync(), runner.NewWorkflowOptions());
        await runner.WaitForEventAsync(parent, e => e.EventType == EventType.TimerStarted);
        await parent.SignalAsync((BackoffCancellation wf) => wf.CancelPersistentAsync());
        return parent;
    }

    public async Task CheckResultAsync(Runner runner, WorkflowHandle parent)
    {
        await parent.GetResultAsync();
        Assert.Equal(1, Volatile.Read(ref localAttempts));
        Assert.Equal(1, Volatile.Read(ref persistentAttempts));
    }

    public async Task CheckHistoryAsync(Runner runner, WorkflowHandle parent)
    {
        await runner.CheckCurrentHistoryAsync(parent);
        var events = (await parent.FetchHistoryAsync()).Events;
        Assert.True(events.Count(e => e.EventType == EventType.MarkerRecorded &&
            e.MarkerRecordedEventAttributes.MarkerName == "core_local_activity") >= 2);
        Assert.Single(events.Where(e => e.EventType == EventType.TimerCanceled));
    }
}
