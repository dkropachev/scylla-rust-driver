# Connection admission

Set the [verifier environment](README.md#individual-proof-adapters) before running the commands below.

The claim concerns one attempt to open a connection. The driver returns
the connection and its failure receiver together, after all required
checks pass and a final check finds no published router failure. A failure
after this observation can race handoff. The owner must still watch the
returned receiver. Pool membership, USE and topology identity are separate
checks. In particular, a reported Scylla host ID is an optional routing
hint here. It does not authenticate a peer.

## Admission and interruption

1. Resolve the configured address translation for a translatable peer.
   Use the resulting socket address for both TCP and the TLS identity.
   A contact point or an untranslatable endpoint keeps its supplied
   address. A TCP timeout returns `ConnectTimeout`. The configured
   connection timeout covers TCP only. An outer deadline can cancel
   the whole setup future by dropping it.
2. With no TLS context the driver uses the original stream. With OpenSSL,
   create the configured SSL object, set the connection state and IP
   verification parameter, wrap the stream and require a successful
   handshake. This includes the legacy raw context. With rustls, construct
   the connector from the configured client and pass the translated IP
   as the server name. There is no retry in plain mode on TLS failure.
3. Only the selected stream enters the router. It is private to setup.
   OPTIONS must return SUPPORTED. Install the negotiated features and
   send STARTUP. [Framing](FRAMING.md) checks the compression choice and
   response decoding independently.
4. READY after STARTUP requires no exchange, even if a provider is
   configured. AUTHENTICATE requires a provider. Send its initial response,
   then pass each AUTH_CHALLENGE to the same session. Each evaluation
   replaces only the next response. AUTH_SUCCESS must pass the session's
   final callback. READY at this point is an error. The exchange also
   observes router failure while a callback is waiting.
5. A control connection additionally requires READY after REGISTER.
   `finish_setup` checks the original stream slots for an already
   published error. A failure between the router's broadcast and receiver
   notification is therefore observed even if a callback just succeeded.

A rejected check, EOF or setup error cannot transfer the partially opened
connection. Dropping the attempt cancels its pending child. A socket
still in setup belongs to that future. After spawning the router, the
connection owns its abort-on-drop handle. Dropping the handle requests
termination. The router drops the stream when the executor runs cleanup.
A stopped task registry drops the unspawned future. No guarantee concerns
when the peer observes closure or whether it already processed a request.

## Diagnostics and trust

Authentication callback errors retain their stage and discard free-form
provider text. For AUTH_RESPONSE and REGISTER the driver suppresses
warning logs, discards the peer's error reason and retains the database
code. Unexpected structured errors are represented by their numeric code.
Other query warnings and the CQL wire format are unchanged.

The diagnostic claim covers driver-produced authentication errors and
warning handling for those requests. It assumes providers keep credentials
out of their own logs, transport errors and unrelated outputs. It excludes
wire captures, process memory, arbitrary application formatting and a peer
replaying data in an unrelated message. The code makes no claim about
zeroizing buffers. Plain connections provide no transport confidentiality.

* OpenSSL and rustls own handshake correctness, certificate checks and
  session resumption under the selected configuration. Passing an IP
  parameter alone gives no assurance for an unverified raw context or a
  custom verifier. The caller must configure appropriate trust roots and
  checks. A rejected ticket can fall back to a full TLS handshake.
* External authenticators implement the protocol they claim to support,
  return a valid initial token and session or an error, and safely handle
  cancellation. A peer must follow the CQL stream and server authentication
  protocol. A dishonest success report cannot be detected by the driver.
* Assume normal Rust moves and drops, terminating synchronous work,
  functioning Tokio IO, timers, task abort and wake delivery, and the
  documented library behavior for `select`, `Try`, conversions and closures.
  These are conditional source results. Panic, abort, resource exhaustion,
  provider internals, full Rust refinement and executable preservation are
  outside this suite.

## Replay

Prepare the experiment lockfile and use the pinned image and mounts in
[the experiment guide](README.md). Supply a fresh output directory in a
clean driver checkout. CI runs this after the framing checks.

```sh
CARGO_PROFILE_DEV_DEBUG=0 python3 "$ADAPTERS/connection_setup.py" build/check/setup
cargo +stable test --locked -p scylla --lib --features openssl-010,rustls-023 setup_
cargo +stable test --locked -p scylla --test frame_transport
```

`source.json` records four independent compiler runs for the default,
OpenSSL, rustls and combined dev configurations. The adapter checks normal
promoted paths to a suspension, first backedge or return, with explicit
arguments, result discriminants, error continuations and handoff identity.
It links each suspension to the repoll of the saved future. The drop
check follows the unconditional prefix of the generated destructor, using
saved local identities even when rustc shares a drop tail. The remaining
conditional drop flags in TCP and TLS setup rely on the Rust move/drop
contract. Reviewed source spans cover opaque literals and adapters, including
the OpenSSL ticket wrapper. Their hashes detect changes.

The adapter generates the distinct sequences of checked outcomes and
their observed continuations in `Setup.antt`. Both kernels check those rows
and the universal admission law by composition and induction over arbitrary
finite challenges. The source controls alter operands, swap error branches,
remove drops, expose diagnostic text, advance past a pending check or
hand off after a published failure. They run before any freshness check on
the altered paths. The original compiler binding is retained independently.

`safety/report.json` and `temporal/report.json` retain separate model
receipts, assumptions and checked negative examples. Progress needs
service of the wire and callbacks and a finite exchange. A silent peer,
a stalled callback or endless challenges defeat unconditional completion.
The release proof separately needs the owner to be dropped and abort
cleanup to receive executor service. There is no wall-clock bound.

The loopback tests use synthetic tokens and fresh, explicitly trusted
certificates. They check a translated address with matching and mismatched
IP identities, cancel in TCP and TLS, and interrupt every CQL wire and
callback wait. They also cover zero and repeated challenges, a missing
authenticator, rejected callbacks and echoed warnings. They wait for router
destruction without invoking a global shutdown.
