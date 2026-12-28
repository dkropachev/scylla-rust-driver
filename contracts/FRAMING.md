# CQL v4 transport framing

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

The connection consumes a nine-byte big-endian header and exactly the
declared number of body bytes. A buffered socket may fetch more, but the
next logical read starts at the following header. See the
[CQL v4 specification, sections 1–2, 4 and 5](https://github.com/apache/cassandra/blob/a39f3b066f010d465a1be1038d5e06f1e31b0391/doc/native_protocol_v4.spec).

| Offset | Field | Interpretation |
| --- | --- | --- |
| 0 | Direction and version | Requests use 0x04. Only 0x84 is a response. |
| 1 | Flags | 0x01 compression, 0x02 tracing, 0x04 custom payload, 0x08 warnings. Ignore reserved bits. |
| 2–3 | Signed stream | 0 through 32767 address slots. −1 is the event stream. Ignore other negative streams. |
| 4 | Opcode | 0 ERROR, 2 READY, 3 AUTHENTICATE, 6 SUPPORTED, 8 RESULT, 12 EVENT, 14 AUTH_CHALLENGE, 16 AUTH_SUCCESS. |
| 5–8 | Length | Encoded body bytes, excluding the header. Zero and 268435456 are both allowed. |

## Size and compatibility

The driver implements the v4 wire length ceiling as 256 MiB for the body.
This rejects negative lengths interpreted as unsigned, before body
allocation. The separate **local** 256 MiB uncompressed limit applies
to both requests and responses. A larger payload could previously pass
if its encoded representation fit. The wire length alone cannot bound
expansion. The driver now rejects this case even for a peer willing to
accept it. Reduce page sizes or split large batches when appropriate.

The plain request path and the default compressed request serializer
check the required lower size bound before reserving. A very large
optional upper estimate has no effect. The trait requires a correct
lower bound. The actual size is checked again before compression and
before narrowing the encoded length. Custom serializers must append
without changing the existing prefix, provide truthful bounds and manage
their own allocations. An unknown exact size can let a serializer grow
past the limit before returning. Overridden `to_bytes` implementations
control their internal reservations too.

The encoder checks sizes before adding the header and narrowing to u32.
The compressor can need scratch space larger than a frame. LZ4 uses a
temporary before appending its four-byte prefix and block. Snappy reserves
its worst-case size before adding to the existing offset, then truncates
to the actual output. A failed append can leave a partial buffer. Discard
an unfinished request. Extension counts are u16. String and byte readers
check each field against the available slice. Per-body limits do not bound
aggregate memory across concurrent requests, nested message allocations,
callbacks or total process memory.

## Negotiation and parser boundary

OPTIONS and STARTUP requests are plain. Only a requested algorithm listed
in SUPPORTED is sent in STARTUP. Publish that choice to both ordinary
waiters and the event reader before STARTUP, since its reply can already
be compressed. Missing or unsupported choices leave compression disabled.
An unflagged reply always uses the original body, even after negotiation.

A flagged reply requires the selected algorithm. LZ4 takes a big-endian
four-byte output length followed by the raw block. Snappy reads the raw
block length and receives the entire block, including its prefix.
Validate the advertised output size before allocating either destination.
A decoder error or a different actual length rejects the body. The CQL
compression flag carries no algorithm identifier. Different decoders can
in principle accept the same bytes. Agreement on the codec is essential.

Parse flagged prefixes in order of tracing UUID, warnings string list
and custom payload bytes map. The opcode parser gets only the remainder.
RESULT also gets the caller's cached metadata and negotiated features.
ERROR receives the negotiated features. READY may ignore trailing data,
as permitted for forward extensions. The outer cursor is already past
the entire frame, independently of any unconsumed inner bytes.

## Connection state

* A short header, wrong direction or version, unknown opcode, excessive
  wire length, short body or I/O error terminates the reader. The router
  closes the transport and fails unresolved waiters with the original
  error. A partially consumed read cannot be restarted on the same
  stream without accounting for the prefix.
* A complete matching reply is dispatched before payload parsing.
  Decoder, extension and message errors fail that request. The next frame
  remains available. A handshake error instead aborts setup. A late
  orphan reply releases its slot. An unsolicited or duplicate response
  closes the connection.
* A subscribed event is parsed in the router. Malformed events,
  unexpected message kinds and a closed event channel are fatal.
  Without an event sender the reader skips the frame.
* A peer's length field defines the boundary. If it falsely includes bytes
  from a subsequent message there is no independent boundary marker.
  Neither resynchronization nor detection of every such lie is guaranteed.

## Evidence

`Frames.antt` proves exact decomposition for arbitrary complete input
and inductively reconstructs any completed sequence of positive chunks.
It proves the header and size laws, bounded codec selection, prefix order,
payload and error isolation, routing cases and request header layout.
`accepted_frame` relates a decoded and stripped frame to the result of the
specified opcode parser and an arbitrary untouched suffix. External codec,
prefix and message semantics are premises. The three counterexamples
remove peer length agreement, algorithm agreement and correct prefix
consumption respectively. Each positive theorem has an independently
rejected mutation. Both kernels recheck all positive claims and witnesses.

`frame_sources.py` independently checks normal promoted compiler paths
in the ordinary dev profile. These include both length gates, both decoder
switches, each prefix call, eight opcode dispatches, typed error paths,
compressor reservations and use of the shared negotiated choice. It
reuses the reader and ownership checks. The two codec switches inspect
the same immutable argument. The path enumerator also explores infeasible
mixed-tag pairs, so check each arm's inputs even on those paths.
Where the extractor cannot represent a whole body, the checks rely on
reviewed compiler-selected spans and specific call dependencies. This
includes the logging loop in `parse_response`, header assembly in
`SerializedRequest::make` and the cursor callback in `parse_prefix`.
Altered MIR checks run before freshness checks, including a larger limit
and a reversed decoder switch. Full Rust refinement, codec internals,
all nested message semantics, process failure and allocation exhaustion
remain outside these claims.

[Reader progress](READER.md) separately checks temporal validity, including
the service needed to complete reads and publish failures. A silent peer
can keep a read pending. No unconditional completion time follows.

Run the stable tests from a locked checkout.

```sh
cargo +stable test --locked -p scylla --lib reader_tests
cargo +stable test --locked -p scylla --test frame_transport
```

Inside the pinned image, after the source job has populated
`build/check/inventory`, run `python3 "$ADAPTERS/frames.py" build/check`.
The job requires a clean matching revision and a fresh `build/check/frames`
directory. It retains `source.json`, the two-kernel report under
`positive`, each rejected module and diagnostic under `negative`, and
`summary.json`. Both proof CI selections run this suite.
