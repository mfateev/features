namespace child_workflow.cancel_wait_requested;

using Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Exceptions;
using Temporalio.Features.Harness;
using Temporalio.Worker;
using Temporalio.Workflows;
using Xunit;

class Feature : IFeature
{
    [Workflow]
    class Parent
    {
        private bool cancelRequested;
        private bool finishRequested;
        private bool cancelAcknowledged;

        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            using var cancellation = new CancellationTokenSource();
            var child = await Workflow.StartChildWorkflowAsync(
                (Child wf) => wf.RunAsync(),
                new()
                {
                    Id = $"{Workflow.Info.WorkflowId}-child",
                    CancellationType = ChildWorkflowCancellationType.WaitCancellationRequested,
                    CancellationToken = cancellation.Token,
                    ParentClosePolicy = Temporalio.Workflows.ParentClosePolicy.Abandon,
                });
            await Workflow.WaitConditionAsync(() => cancelRequested);
            cancellation.Cancel();
            try
            {
                await child.GetResultAsync<string>();
                throw new InvalidOperationException("Child completed instead of cancelling");
            }
            catch (CanceledFailureException)
            {
                // The child handle resolves when the cancellation request is acknowledged.
            }
            catch (ChildWorkflowFailureException e) when (e.InnerException is CanceledFailureException)
            {
                // The SDK may wrap the cancellation in a child failure.
            }
            cancelAcknowledged = true;
            await Workflow.WaitConditionAsync(() => finishRequested);
            return "cancel-acknowledged";
        }

        [WorkflowSignal]
        public Task CancelChildAsync()
        {
            cancelRequested = true;
            return Task.CompletedTask;
        }

        [WorkflowSignal]
        public Task FinishAsync()
        {
            finishRequested = true;
            return Task.CompletedTask;
        }

        [WorkflowQuery]
        public bool Acknowledged() => cancelAcknowledged;
    }

    [Workflow]
    class Child
    {
        private bool released;

        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            await Workflow.WaitConditionAsync(() => released, CancellationToken.None);
            Workflow.CancellationToken.ThrowIfCancellationRequested();
            throw new InvalidOperationException("Child was not cancelled");
        }

        [WorkflowSignal]
        public Task ReleaseAsync()
        {
            released = true;
            return Task.CompletedTask;
        }
    }

    public void ConfigureWorker(Runner runner, TemporalWorkerOptions options) =>
        options.AddWorkflow<Parent>().AddWorkflow<Child>();

    public async Task<WorkflowHandle?> ExecuteAsync(Runner runner)
    {
        var parent = await runner.Client.StartWorkflowAsync(
            (Parent wf) => wf.RunAsync(), runner.NewWorkflowOptions());
        await runner.WaitForEventAsync(parent,
            e => e.EventType == EventType.ChildWorkflowExecutionStarted);
        var child = runner.Client.GetWorkflowHandle($"{parent.Id}-child");
        await runner.WaitForEventAsync(child,
            e => e.EventType == EventType.WorkflowTaskCompleted);
        await parent.SignalAsync((Parent wf) => wf.CancelChildAsync());
        await runner.WaitForEventAsync(parent,
            e => e.EventType == EventType.ExternalWorkflowExecutionCancelRequested);

        var acknowledged = false;
        for (var i = 0; i < 100; i++)
        {
            if (await parent.QueryAsync((Parent wf) => wf.Acknowledged()))
            {
                acknowledged = true;
                break;
            }
            await Task.Delay(100);
        }
        if (!acknowledged)
        {
            var parentTypes = string.Join(",", (await parent.FetchHistoryAsync()).Events
                .Select(e => e.EventType));
            var childTypes = string.Join(",", (await child.FetchHistoryAsync()).Events
                .Select(e => e.EventType));
            throw new Xunit.Sdk.XunitException(
                $"Child cancellation acknowledgement not observed: parent={parentTypes}, child={childTypes}");
        }
        var beforeRelease = await parent.FetchHistoryAsync();
        Assert.Single(beforeRelease.Events.Where(e =>
            e.EventType == EventType.ExternalWorkflowExecutionCancelRequested));
        Assert.DoesNotContain((await child.FetchHistoryAsync()).Events,
            e => e.EventType == EventType.WorkflowExecutionCompleted);

        await runner.StopWorker();
        runner.StartWorker();
        Assert.True(await parent.QueryAsync((Parent wf) => wf.Acknowledged()));
        await child.SignalAsync((Child wf) => wf.ReleaseAsync());
        var failure = await Assert.ThrowsAsync<WorkflowFailedException>(
            () => child.GetResultAsync<string>());
        Assert.IsType<CanceledFailureException>(failure.InnerException);
        await parent.SignalAsync((Parent wf) => wf.FinishAsync());
        return parent;
    }

    public async Task CheckResultAsync(Runner runner, WorkflowHandle parent) =>
        Assert.Equal("cancel-acknowledged", await parent.GetResultAsync<string>());

    public async Task CheckHistoryAsync(Runner runner, WorkflowHandle parent)
    {
        await runner.CheckCurrentHistoryAsync(parent);
        var parentEvents = (await parent.FetchHistoryAsync()).Events;
        var childEvents = (await runner.Client.GetWorkflowHandle($"{parent.Id}-child")
            .FetchHistoryAsync()).Events;
        Assert.Single(parentEvents.Where(e =>
            e.EventType == EventType.RequestCancelExternalWorkflowExecutionInitiated));
        Assert.Single(parentEvents.Where(e =>
            e.EventType == EventType.ExternalWorkflowExecutionCancelRequested));
        Assert.Single(childEvents.Where(e =>
            e.EventType == EventType.WorkflowExecutionCancelRequested));
        Assert.Single(childEvents.Where(e =>
            e.EventType == EventType.WorkflowExecutionCanceled));
    }
}
