# Initial cross-SDK results

Tested against Temporal dev server 1.32.2. The feature requires the parent to
observe `WAIT_CANCELLATION_REQUESTED` after the server records
`ExternalWorkflowExecutionCancelRequested`, while the Child remains open.

| SDK | Version tested | Result |
| --- | --- | --- |
| Java | 1.41.1 | Passed, including worker restart and history replay. |
| Python | 1.37.0 | Parent remained blocked after the acknowledgement. |
| TypeScript | 1.27.0 | Parent remained blocked after the acknowledgement. |
| .NET | 1.22.0 | Parent remained blocked after the acknowledgement. |

For the three failing runs, the parent history contained one
`RequestCancelExternalWorkflowExecutionInitiated` and one
`ExternalWorkflowExecutionCancelRequested`; the Child history contained
`WorkflowExecutionCancelRequested` and a completed Workflow Task, with the
Child still open. The parent's query still reported that its child result had
not resolved after 10 seconds. A separate Python diagnostic released the Child
after that timeout; only then did the parent observe the child result. This
suggests that these SDK versions wait for Child closure in a mode intended to
wait for cancellation request acknowledgement. It does not establish which
layer causes the behavior.

The validator's Lean proof makes acknowledgement-time resolution conditional
on the `ChildWorkflowCancelOnRequest` compatibility flag: live Core can record
the flag when SDK metadata is writable, while replay reads the flag from
history. A captured failing Python 1.37.0 parent history has 18 events. Its
`ExternalWorkflowExecutionCancelRequested` is event 15 and the next
`WorkflowTaskCompleted` is event 18. The recorded SDK metadata contains Core
flags `[2, 3, 4, 1]`, with no flag 6 (`ChildWorkflowCancelOnRequest`). This
supports the older-Core explanation for that run; it is not a counterexample
to the conditional proof for the validator's pinned Core revision. The exact
recorded flags for the TypeScript and .NET runs have not been checked.

This is distinct from [sdk-rust #1768](https://github.com/temporalio/sdk-rust/issues/1768)
and its proposed [fix #1773](https://github.com/temporalio/sdk-rust/pull/1773).
That issue requires the Child to continue-as-new: Core pins the cancellation
request to the first run ID, so the current Child run never records
`WorkflowExecutionCancelRequested`. This feature does not continue-as-new, and
its Child history does record that event. The request reached the Child; the
observed gap is the parent's result resolution after acknowledgement. Both
issues exercise the Rust Core child cancellation machinery, but changing the
cancel command's run ID alone would not address this scenario.

Reproduce with `go run . run --lang <java|py|ts|cs>
child_workflow/cancel_wait_requested` from the repository root. Each run starts
its own Temporal dev server. Go is not included because its public Child
Workflow options do not expose this cancellation mode.
