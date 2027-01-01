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

## From protocol values to retry decisions

A `BATCH` timeout means the batch log was written successfully. A
`BATCH_LOG` timeout occurred while writing the log. The [protocol
decoder](../../scylla-cql-core/src/frame/response/error.rs) distinguishes
these cases. The [default retry session](../../scylla/src/policies/retry/default.rs)
passes the batch-log flag to `retry_write` only for `WriteType::BatchLog`.

The two-profile proof covers the Boolean predicate in the table above.
The unit test `limited_retry_decisions_preserve_independent_session_state`
also exercises the conversion from protocol names, including an unknown
name, and the session decision. It checks both idempotency values, serial
and ordinary consistency, and each combination of prior retry flags.
An ineligible timeout must leave the write retry available for a later
eligible request if the session has not spent it.
