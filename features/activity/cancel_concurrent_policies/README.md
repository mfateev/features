# Concurrent Activity cancellation policy isolation

Run three heartbeating Activities concurrently. Cancel them in one Workflow Task:
one uses `TRY_CANCEL`, and two use `WAIT_CANCELLATION_COMPLETED`. The first
wait-mode Activity accepts cancellation but returns success; the second reports
cancellation. The try-mode Activity returns success after its Workflow future has
already resolved as cancelled.

The Workflow must resolve the try-mode future immediately, leave both wait-mode
futures pending until their Activity outcomes arrive, and route those outcomes to
the correct futures. The runner waits for all three Activities to start before
triggering cancellation. It releases the try-mode Activity first and waits for
its late success event while the parent is still open; only then does it release
the two wait-mode Activities. The history must contain one cancellation request
per scheduled Activity, two Activity completions, and one Activity cancellation.
The runner's normal current-history replay applies where supported by the SDK
harness.

The feature checks live event IDs and counts rather than pinning a full history:
the order in which three Activity Tasks start can vary between runs.

This exercises simultaneous cancellation commands, late Activity results, and
the policy-dependent resolution rule in `DirectCancellationPolicies.lean`.
