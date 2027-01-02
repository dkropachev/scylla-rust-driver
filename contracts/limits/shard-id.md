# Shard identifiers

With N shards, the valid identifiers are the N consecutive integers starting
at zero. In particular, N itself is outside the range. A count of zero admits
no identifier, although the connection setup requires a nonzero count.

This candidate covers the unsigned 16-bit validity test only. It makes no
claim about decoding the shard count, token distribution, port selection or
the identity of the server that accepted a connection. Independent review
is outstanding.
