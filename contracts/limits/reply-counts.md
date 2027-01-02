# Reply counts in the downgrading policy

The [downgrading retry policy](../../docs/source/retry-policy/downgrading-consistency.md)
distinguishes two questions.

* Did fewer replicas respond than the consistency level requires? The
  shortfall predicate must be false at equality and above the threshold.
* Did at least one replica acknowledge the write? Zero and negative counts
  must both yield false. Every positive count must yield true.

The first question compares two signed counts without subtracting them.
The second uses zero as a fixed threshold. Both predicates cover all signed
32-bit inputs. This does not validate protocol fields or authorize a
consistency downgrade. The retry budget, write type, chosen consistency
level and target are separate decisions.

These are candidate requirements awaiting independent review.
