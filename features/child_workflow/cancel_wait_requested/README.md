# Child Workflow cancellation waits for the request acknowledgement

Java runs this check. The Python, TypeScript, and .NET implementations are
temporarily named `feature.<language>.disabled`, so the runner does not discover
them. Their bundled Rust Core revisions do not include the acknowledgement-time
resolution fix, which exists in [sdk-rust commit ee74fc8](https://github.com/temporalio/sdk-rust/commit/ee74fc83b676941e7a56de734f5b53da42068cd7)
but has not reached `sdk-rust` main. Rename each file back to
`feature.<language>` after validating an SDK build that includes the fix.
See [FINDINGS.md](FINDINGS.md) for the observed results.

The parent starts a Child Workflow with `WAIT_CANCELLATION_REQUESTED`, waits for
the Child to start, then cancels it. The Child receives the cancellation request
but remains open until explicitly released. The parent's child future must
resolve as canceled after the server acknowledges the request, before the Child
finishes. After a worker restart, the Child acknowledges cancellation and
closes as canceled. The parent remains able to finish with its earlier result.

The feature checks the parent and Child histories, including one cancellation
request and the Child's later cancellation, and replays both histories.
This covers the acknowledgement, later Child closure, and replay paths together.

Go is not included because its public Child Workflow options expose only
immediate cancellation and waiting for Child completion, not waiting for the
cancellation request acknowledgement.
