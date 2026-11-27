# Initial cross-SDK results

Tested with Temporal dev server 1.32.2.

| SDK | Version | Result |
| --- | --- | --- |
| Go | 1.52.0 | Passed local backoff, persistent timer cancellation, and replay. |
| Java | 1.41.1 | Cancellation during local backoff did not stop retries. |
| Python | 1.37.0 | Passed both backoff paths. |
| TypeScript | 1.27.0 | Passed both backoff paths. |
| .NET | 1.22.0 | Passed both backoff paths and replay. |

The Java Workflow started a Local Activity with a one-second retry interval.
After the first attempt failed, a separate control Local Activity returned and
the Workflow canceled the first Activity's `CancellationScope` before its next
attempt. The Activity still ran attempts 2 and 3. Its Promise failed with
`ActivityFailure` and `RETRY_STATE_MAXIMUM_ATTEMPTS_REACHED`, rather than a
cancellation failure. The parent Workflow failed.

In a separate diagnostic, the first path was bypassed so the Java Workflow
could reach the persistent backoff path. The driver observed `TimerStarted`,
signaled the Workflow to cancel, and the Activity still ran attempts 2 and 3
before failing the Workflow. The bypass is not part of the committed feature.

The current Java SDK source has a `TODO` in
[`LocalActivityStateMachine.cancel()`](https://github.com/temporalio/sdk-java/blob/main/temporal-sdk/src/main/java/io/temporal/internal/statemachines/LocalActivityStateMachine.java#L216-L218)
and implements it as a no-op. That is consistent with these observations.
The Go check remains active; the Java reproducer is retained but disabled so
the known failure does not make the features suite fail.
