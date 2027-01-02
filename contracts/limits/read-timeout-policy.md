# Read-timeout retry eligibility

The [default policy decision matrix](../../docs/source/retry-policy/default.md)
allows another attempt when enough replicas replied to meet the requested
consistency level but the replies did not include data. Meeting the threshold
exactly is sufficient. Statement idempotency does not change this test.

| Replies compared with the threshold | No data | Data present |
| --- | --- | --- |
| Fewer | Ineligible | Ineligible |
| Equal | Eligible | Ineligible |
| More | Eligible | Ineligible |

The candidate covers the signed counts passed to the eligibility predicate,
including negative values. Only their relative order matters. Validating the
counts on the wire, checking serial consistency, enforcing a single retry and
choosing the coordinator each require separate evidence.

The matrix documents existing behavior. Independent review of this requirement
is still outstanding.
