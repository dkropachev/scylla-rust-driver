# Write-timeout retry eligibility

The driver follows the [default retry policy](../../docs/source/retry-policy/default.md).
Its reference policy is the [DataStax Java driver 4.11 policy for write
timeouts](https://docs.datastax.com/en/developer/java-driver/4.11/manual/core/retries/index.html).
That policy requires both an idempotent statement and a timeout on the
batch log before the default policy can consider another attempt.

| Idempotent | Batch log | Eligible |
| --- | --- | --- |
| No | No | No |
| No | Yes | No |
| Yes | No | No |
| Yes | Yes | Yes |

Here eligibility concerns the write-timeout predicate only. A separate
decision has to enforce the retry limit and choose the coordinator. The
predicate cannot guarantee that a remote operation was applied exactly once.
