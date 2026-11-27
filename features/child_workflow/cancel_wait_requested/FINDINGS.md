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
history. The Rust Core source bundled with Python 1.37.0 does not show this
acknowledgement routing. Before treating these results as a regression in the
proved Core revision, check each SDK's bundled Core revision and the recorded
SDK metadata. The observed behavior may be version skew or an API contract gap.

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
