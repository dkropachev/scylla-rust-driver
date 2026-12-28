# CQL cell contract

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

This contract covers the built-in production implementations of
`SerializeValue`, `DeserializeValue` and their type checks in
`scylla-cql-core`. The compiler matrix in `codec_sources.py` includes
macro-generated methods, borrowed forms, both versions of num-bigint,
secret wrappers and read-only iterators. Default and all-feature captures
have 176 and 213 methods per profile respectively. A new method, a missing
tuple arity or a missing feature implementation fails the reconciliation.
See [extension contracts](EXTENSIONS.md) for downstream derives and
the assumptions required of user codecs.

## Domain and observations

Use matching column metadata and call the target's type check before
deserializing. Some implementations rely on that check and can panic if
it is bypassed. The wire order is big endian. An admissible frame is finite,
has representable counts, dimensions, lengths and vector stride products,
and fits in available memory and stack space. Every component must meet
the same conditions recursively. The result is compared with the following
observation of the input. A representation shared by different Rust types
need not preserve the chosen wrapper, allocation, borrow or iteration order.

| CQL type | Payload and observation |
|---|---|
| TinyInt, SmallInt, Int, BigInt, Counter | Signed two's complement, respectively 1, 2, 4, 8, 8 bytes. Counter is a separate tag. |
| Float, Double | IEEE bits, including signed zero and NaN payloads, 4 or 8 bytes. |
| Boolean | Exactly one byte. Zero means false. Any other byte decodes to true and writes as one. |
| Uuid, Timeuuid | Exactly 16 bytes in network order. Observe the bytes, including bits masked by timeuuid ordering. No version check. |
| Inet | IPv4 or IPv6 octets, respectively 4 or 16 bytes. |
| Blob | Any octet string, including zero bytes. Vec of u8, slice, Bytes, or a write-only fixed array. |
| Text, Ascii | Valid UTF-8 or its ASCII subset, including empty text. Both string codecs accept either tag. The reader enforces the subset. |
| Varint | Nonempty signed big-endian integer. Native owned and borrowed forms retain bytes. External integers may normalize redundant sign bytes. |
| Decimal | Four-byte signed scale followed by nonempty Varint digits. Observe scale and integer. BigDecimal scale must fit i32. |
| Date | Unsigned four-byte day number with epoch at 2^31. External dates must be representable on both sides. |
| Time | Eight-byte nanoseconds since midnight, from zero through 86,399,999,999,999. Chrono leap seconds cannot be written as Time. |
| Timestamp | Eight-byte signed Unix milliseconds. Compare instants at millisecond precision, discarding the original time zone. |
| Duration | Zig-zag signed VInts for months, days and nanoseconds in order. The first two must fit i32, the last i64. A server may additionally restrict signs. |

The date and time adapters include chrono 0.4 and time 0.3. Integer and
decimal adapters include num-bigint 0.3 and 0.4 and bigdecimal 0.4. Box,
Arc, Cow, references and secrecy 0.8 and 0.10 wrappers delegate to the
underlying type. A borrowed slice or string preserves its extent within
the frame lifetime. The raw FrameSlice and FrameSliceWithMetadata readers
expose the original optional bytes. For the feature adapters, conversion
to and from the wire observation is an explicit external premise.

### Nested values

* An ordinary cell starts with a signed i32 byte count, then exactly the
  payload. A request uses -1 for null and -2 for unset. Other negative
  request lengths are invalid. Unset and MaybeUnset's unset variant are
  write-only. A response uses `read_bytes_opt`, where every negative length
  decodes to null. Option maps null to None and delegates non-null values.
  A strict reader reports ExpectedNonNull. List, set and map readers treat
  a null collection as empty. Nested Option layers cannot distinguish two
  paths that both encode null.
* Zero payload is distinct from null. MaybeEmpty and dynamic Empty writes
  require `supports_special_empty_value`, which excludes Counter, Duration,
  collections and UDTs. MaybeEmpty reads zero bytes as Empty. CqlValue
  preserves natural empty text, ASCII and blob values and otherwise maps a
  zero-length payload to Empty. Observe the decoded column tag and this
  empty-value convention, including for a zero-field tuple.
* List and set start with an i32 count and one ordinary cell per element.
  Map counts pairs and writes key before value. Each count is nonnegative.
  Compare lists in order, sets by membership and maps by unique key and
  associated value. Hash iteration can permute the output. Require unique
  keys and set elements under the target equality. A Vec can also observe
  set elements in wire order. Set targets require a Set column.
* A vector has the declared dimension, without a count. Boolean, Int, Float,
  Double, BigInt, Timestamp, Uuid and Timeuuid have unprefixed elements of
  their fixed widths. Nested fixed vectors multiply the stride. Other
  elements carry an unsigned VInt byte count. Neither form admits null or
  unset elements. A fixed element must have its full width, excluding the
  special empty form. Iterator and bulk reads select the same complete
  chunks. Bulk collection sends a truncated remainder through the iterator.
* Tuple and UDT fields use ordinary cells with no count. Rust tuples write
  arities 1 through 16, and read arities 0 through 16. A writer may supply
  fewer fields than the schema, but the typed reader checks its full arity.
  At an empty suffix, trailing fields decode as null. Dynamic UDT writes
  check keyspace and name, process fields in schema order and fill missing
  names with null. Unknown names cause a leftover-field error. Require
  unique supplied names. The UDT iterator distinguishes missing fields from
  explicit null. The dynamic decoder collapses the two. Compare by schema
  position after that normalization.

These are codec laws. The server may narrow admissibility or canonicalize
values further. For example the string serializer accepts non-ASCII text
under Ascii, the raw time serializer can emit out-of-day nanoseconds and
the raw integer constructors permit empty digit arrays. The corresponding
strict decoders reject those payloads. A null sent through a writer with no
length prefix still appends the four-byte sentinel. None of these inputs
satisfies the round-trip domain. No new validation or wire change is implied.

## Error and buffer contract

The direct writer checks its size before appending. Wrong native type,
unsupported special empty, wrong vector dimension and direct size overflow
fail before writing. A builder reserves -3 for ordinary length, one zero
byte for a VInt, or nothing for fixed vectors. Count or decimal scale overflow,
a child failure, leftover UDT field or finish overflow can leave that reserve
and the partial payload behind. Discard the unfinished cell. Finishing
patches the actual i32 length or moves the VInt payload right to open space
for extra prefix bytes. A containing operation may independently roll back.

A short i32 header or truncated ordinary payload causes a raw read error
and leaves FrameSlice unchanged. In contrast the low-level reader working
on a temporary slice may already have consumed the header. A complete cell
commits the outer cursor before any typed failure. Invalid width, invalid
UTF-8 or ASCII, bad inet length, empty digits, truncated scale, failed VInt
read or conversion overflow thus preserve the following column. A complete
zero-length decimal fails the strict nonempty guard. Lengths 1 to 3 fail
scale decoding and 4 fails the unscaled-value guard. A count read rejects
short or negative counts. A map iterator requests two cells per entry even
when the first fails and reports raw errors before typed key and value
errors. Tuple, UDT and collection errors preserve the field or element
context where supplied. A vector advances its remaining count on each
attempt. A truncated fixed element leaves its byte cursor unchanged, while
a variable element can consume the VInt prefix before failing. A short
VInt suffix can consume its first byte.

Exact consumption is measured at the outer frame. Collection readers stop
at the count, tuple and UDT readers at the schema, vector readers at the
dimension and Duration after three VInts. Extra bytes **inside** such a
payload can go unread. No trailing-byte rejection is claimed there.

## Evidence and proof boundary

`Codec.antt` proves preservation of normalized finite trees by structural
induction over atom, framed blob, word, ordered pair and framed subtree.
The parser returns a value and an arbitrary unchanged suffix. The schema
records widths of fixed atoms and unrolls heterogeneous fields. A variable
leaf reads its own length. Separate induction recovers homogeneous slots
from the wire count or vector dimension. Header, endianness, VInt, zig-zag,
checked cursor, guard and failed-write theorems make the assumptions explicit.
The adapter law lifts a supplied conversion law through a byte frame.
The time laws prove sub-day field conversion, the day bound, the calendar
bias calculation and the sub-millisecond remainder for normalized timestamps.
The external libraries supply valid calendar fields, the epoch and the
UTF-8 decision. They also determine which external values are in range.

The inductive `Admits` relation and `metadata_round` prove a second
round trip with a shared metadata tree. Under one schema, each list reads
its own count, each variable field reads its own byte length and each
optional slot reads its own null marker. The `mixed_counts` and
`mixed_nulls` witnesses instantiate these cases, including the nested
value from the prepared statement regression. Normalize a UDT to its
schema-ordered fields and a map to key/value pairs before applying this
theorem. The caller supplies the premises about unique names, keys and
target equality. The map and UDT library operations must honor them.

The malformed-input induction in `scan_prefix` covers any number of
complete nullable cells followed by a short header or payload. A second
induction in `valid_prefix` checks a sequence of accepted non-null values
before the first typed failure. `wrong_element` preserves that failure and
the following inner suffix. `enclosing_frame` preserves the next outer
column even when a child failed. These laws model eager traversal through
the first error. A caller can continue a lazy iterator after that error.
The strict predicates cover fixed width, time range, signed digits, scale,
inet, ASCII and delegated UTF-8 checks. They apply to the selected typed
decoder after its own metadata check. Separate laws cover a short or
negative count, a missing versus explicit-null UDT field, the two raw
map reads and priority of their errors, VInt truncation, and the committed
element cursor on a vector failure. All three builder prefix modes have
failed-write laws. The request-side sentinel and invalid-length laws are
in `Readers.antt`. The target for the present checks is Linux x86-64.

`codec_methods.py` matches all compiler-selected value methods to
expectations for that role and stores the relevant model laws with each
receipt. Each dev and release capture checks 4,646 paths with default
features and 5,124 with all features. These counts include structural
alternatives and repeated prefixes. For generated tuple readers the
checker enumerates the first missing field. After the cursor is empty,
each remaining field receives None and no raw read is permitted. This
uses the same input cursor and the effect of `is_empty`. The checker
compares the field positions, returned tuple and propagated failures
for every such split. It also checks the promoted conversion bodies,
metadata alternatives and numeric byte widths for the native codecs.

`codec_paths.py` checks 41 default-dev helpers through their normal
exits and first loop backedges with 213 paths and 15 additional closure
paths. They cover signed length tags, cursor commits, builder prefixes,
key/value ordering, ordered and indexed UDT lookup, and bulk vector
splitting. `codec_sources.py` separately checks Rust guards, selected
calls, trait identities and macro origins in both profiles. The VInt and
reader suites check lower-level paths.

**Conditional results.** The 76 AnTT theorems concern the normalized
wire semantics under the stated premises. Source correspondence is a
separate structural check of calls, branches, selected operands and
return values. It relies on the pinned compiler and extractor, the
mapping from the checked Rust operations to the model, and the library
contracts above. General MIR refinement remains unproved, including
derivation of every nested error payload and diagnostic. This suite
does not cover stateful user codecs, process failure, panic paths or
compiler preservation.

After the normal contract job and public captures, run
`python3 "$ADAPTERS/codec.py" build/check --full` inside the pinned image.
Omit `--full` for default features only. The job creates a fresh
`build/check/codec` directory for each run. The job retains compiler bindings,
positive logs for both kernels, individual altered modules and their named
proof rejections, source and MIR mutations, elapsed time and peak memory.
The default run rejects 49 source and MIR mutations. The full run
also removes one of the two num-bigint implementations to check the
distinction between dependency versions.
