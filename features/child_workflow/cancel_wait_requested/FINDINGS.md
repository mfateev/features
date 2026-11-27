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

Reproduce with `go run . run --lang <java|py|ts|cs>
child_workflow/cancel_wait_requested` from the repository root. Each run starts
its own Temporal dev server. Go is not included because its public Child
Workflow options do not expose this cancellation mode.
