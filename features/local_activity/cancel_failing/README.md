# Cancel a failing Local Activity during retry backoff

The Go, Python, TypeScript, and .NET implementations run two cancellation paths
in one Workflow. A Local Activity fails its first attempt and enters retry
backoff. The Workflow cancels it before the next attempt and checks that its
result resolves as canceled.
With a short backoff, the retry is held locally. With a longer backoff, the SDK
records a Local Activity marker and starts a server timer; the driver waits for
`TimerStarted` before signaling the Workflow to cancel. The resulting history
must contain the Local Activity markers and exactly one `TimerCanceled` event.
The Go and .NET harnesses also replay the completed Workflow history.

The Java implementation is retained as `feature.java.disabled`. Java 1.41.1
continued retrying after the cancellation scope was canceled in both backoff
modes, so it is not registered in the Java harness. See [FINDINGS.md](FINDINGS.md).
Rename it to `feature.java` and register it in
`harness/java/io/temporal/sdkfeatures/PreparedFeature.java` once the behavior is
fixed.
