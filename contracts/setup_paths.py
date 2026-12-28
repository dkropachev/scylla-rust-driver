"""Check operand and control flow through the promoted connection setup coroutines."""
from collections import Counter

from cpp_contracts.rust_frontend.effects import at, result, trace_effects
from cpp_contracts.rust_frontend.suspension import _await_paths, link_states, trace_poll_paths
from cpp_contracts.shared.schema import canonical_digest

from async_paths import FRAME, RESULT, Path as MirPath, require, yields


class Path(MirPath):
    def next(self):
        require(self.index < len(self.events), "unexpected end of setup path")
        return super().next()


NET = "network::connection::"
CONN = NET + "Connection::"
TLS = "network::tls::"
SSL = TLS + "openssl::"
SPAWN = CONN + "run_router::{closure#0}::spawn_router_and_get_handle"
SETUP = "errors::ConnectionSetupRequestErrorKind"
MAP = "result::Result::<T, E>::map_err"
OPTION = "option::Option::<T>::as_deref"
DEREF = "ops::Deref::deref"
CLONE = "clone::Clone::clone"
NONE = ("construct", "std::option::Option", "None")
A, B, C, D, E, F = (at(FRAME, i) for i in range(6))
OWNER = at(A, "*")
ARG = ("arg", 2)


def ref(value, *fields):
    return ("ref", at(value, *fields))


def mut(value, *fields):
    return ("mut", at(value, *fields))


def finish(p, value, case="Ok"):
    p.finish(("return", ("construct", RESULT, case, value)))


def translate(p, frame):
    if p.branch(OWNER, "ContactPoint", "Peer") == "ContactPoint":
        finish(p, at(OWNER, "ContactPoint", 0, ".address"))
        return "contact"
    host = at(OWNER, "Peer", 0)
    address = at(host, ".address")
    if p.branch(B, "Some", "None") == "None":
        finish(p, p.call("scylla", "cluster::node::NodeAddr::into_inner", address))
        return "no-translator"
    if p.branch(address, "Translatable", "Untranslatable") == "Untranslatable":
        finish(p, at(address, "Untranslatable", 0))
        return "fixed"
    module = "policies::address_translator::"
    ip = at(address, "Translatable", 0)
    peer = ("construct", module + "UntranslatedPeer", "UntranslatedPeer", at(host, ".host_id"), ip,
            p.core(OPTION, ref(host, ".datacenter")), p.core(OPTION, ref(host, ".rack")))
    future = p.call("scylla", module + "AddressTranslator::translate_address", ref(B, "Some", 0, "*"), ref(peer))
    translated = p.poll(future, *yields(frame))
    if translated is None:
        return "pending"
    log = ("closure", frame["def_path"] + "::{closure#0}", ref(ref(ip)))
    p.finish(("return", p.core("result::Result::<T, E>::inspect_err", translated, log)))
    return "translated"


def dial(p, frame):
    tcp, transport = yields(frame)
    future = p.call("scylla", NET + "connect_with_source_ip_and_port", A, at(C, ".local_ip_address"),
                    B, ref(C, ".tcp_socket_options"))
    timed = p.call("tokio", "tokio::time::timeout", at(C, ".connect_timeout"), future)
    out = p.poll(timed, tcp)
    if out is None:
        return "tcp-pending"
    if p.branch(out, "Err", "Ok") == "Err":
        finish(p, ("construct", "errors::ConnectionError", "ConnectTimeout"), "Err")
        return "timeout"
    stream = p.propagate(at(out, "Ok", 0))
    if stream is None:
        return "io"
    initialized = p.poll(p.call("scylla", CONN + "new_with_transport", stream, A, C), transport)
    if initialized is None:
        return "transport-pending"
    p.finish(("return", initialized))
    return "initialized"


def construct(p, frame):
    channel = p.call("tokio", "tokio::sync::mpsc::channel", ("usize", 1024))
    errors = p.call("tokio", "tokio::sync::oneshot::channel")
    slots = p.call("scylla", NET + "stream_slots::StreamSlots::new")
    hint = p.call("tokio", "tokio::sync::Notify::new")
    codec = p.call("std", "std::sync::OnceLock::<T>::new")
    router = ("construct", NET + "RouterHandle", "RouterHandle", at(channel, 0), slots, hint, codec)
    handle = p.call("alloc", "std::sync::Arc::<T>::new", router)
    future = p.call("scylla", CONN + "run_router", p.core(CLONE, ref(C)), A,
                    at(channel, 1), at(errors, 0), p.core(CLONE, ref(handle)), B)
    out = p.poll(future, *yields(frame))
    if out is None:
        return "pending"
    task = p.propagate(out)
    if task is None:
        return "failed"
    connection = ("construct", NET + "Connection", "Connection", task, B, C,
                  p.core("default::Default::default"), handle)
    finish(p, ("tuple", connection, at(errors, 1)))
    return "owned"


def transport(p, frame, features):
    sites = yields(frame)
    stream, mode, spawn = B, "plain", sites[-1]
    tls = at(A, ".tls_config")
    if p.branch(tls, "Some", "None") == "Some":
        selection = p.call("scylla", TLS + "TlsConfig::new_tls", ref(tls, "Some", 0), F)
        if len(sites) == 1:
            # No TLS context is inhabited in the default configuration.
            require(p.index == len(p.events) and not p.path["returned"], "unexpected TLS fallback")
            return "uninhabited"
        selected = p.propagate(selection)
        if selected is None:
            return "config-error"
        # A one-backend build has no enum dispatch in promoted MIR.
        if len(features) == 1:
            mode = "OpenSsl010" if features[0] == "openssl-010" else "Rustls023"
        else:
            mode = p.branch(selected, "OpenSsl010", "Rustls023")
        if mode == "OpenSsl010":
            wait, spawn = sites[:2]
            wrap = p.call("tokio_openssl", "tokio_openssl::SslStream::<S>::new", at(selected, mode, 0), B)
            stream = p.propagate(p.core(MAP, wrap, ("function", TLS + "TlsError::OpenSsl010")))
            if stream is None:
                return "wrap-error"
            pin = p.core("pin::Pin::<Ptr>::new", mut(stream))
            out = p.poll(p.call("tokio_openssl", "tokio_openssl::SslStream::<S>::connect", pin), wait)
            if out is None:
                return mode + "-pending"
            if p.propagate(p.core(MAP, out, ("function", "smallvec::alloc::io::error::<impl std::io::Error>::other"))) is None:
                return mode + "-error"
        else:
            wait, spawn = sites[-3:-1]
            ip = p.core("net::SocketAddr::ip", ref(F))
            name = ("construct", "rustls::pki_types::ServerName", "IpAddress", p.core("convert::Into::into", ip))
            future = p.call("tokio_rustls", "tokio_rustls::TlsConnector::connect",
                            ref(selected, mode, ".connector"), name, B)
            out = p.poll(future, wait)
            if out is None:
                return mode + "-pending"
            stream = p.propagate(out)
            if stream is None:
                return mode + "-error"
    task = p.poll(p.call("scylla", SPAWN, A, stream, C, D, E, F), spawn)
    if task is None:
        return mode + "-spawning"
    finish(p, task)
    return mode + "-spawned"


def tls_config(p):
    context = at(FRAME, "*", ".context")
    mode = p.branch(context, "OpenSsl010", "OpenSsl010Config", "Rustls023")
    selected = ref(context, mode, 0)
    if mode == "Rustls023":
        config = p.core("convert::From::from", p.core(CLONE, selected))
        finish(p, ("construct", TLS + "Tls", mode, config))
    else:
        factory = SSL + ("OpenSsl010Config::" if mode == "OpenSsl010Config" else "") + "new_ssl"
        ssl = p.propagate(p.call("scylla", factory, selected, ARG))
        if ssl is None:
            return mode + "-error"
        finish(p, ("construct", TLS + "Tls", "OpenSsl010", ssl))
    return mode


def openssl(p):
    ctx = p.core(DEREF, ref(FRAME, "*"))
    ssl = p.propagate(p.call("openssl", "openssl::ssl::Ssl::new", ref(ctx, "*")))
    if ssl is None:
        return "construction-error"

    def call(method):
        receiver = p.core("ops::DerefMut::deref_mut", mut(ssl))
        return p.call("openssl", "openssl::ssl::SslRef::" + method, mut(receiver, "*"))

    call("set_connect_state")
    params = call("param_mut")
    addr = p.core("net::SocketAddr::ip", ref(ARG))
    check = p.call("openssl", "openssl::x509::verify::X509VerifyParamRef::set_ip", mut(params, "*"), addr)
    if p.propagate(check) is None:
        return "identity-error"
    finish(p, ssl)
    return "ip-set"


def sensitive(p, frame):
    encoded = p.propagate(p.call("scylla", CONN + "serialize_request", ref(OWNER), ref(B, "*"), C, False))
    if encoded is None:
        return "encoding"
    handle = ref(OWNER, ".router_handle")
    future = p.call("scylla", NET + "RouterHandle::send_request", ref(p.core(DEREF, handle), "*"), encoded)
    out = p.poll(future, *yields(frame))
    if out is None:
        return "pending"
    task = p.propagate(out)
    if task is None:
        return "wire"
    compression = p.call("std", "std::sync::OnceLock::<T>::get", ref(p.core(DEREF, handle), "*", ".compression"))
    codec = p.core("option::Option::<&T>::copied", compression)
    response = p.propagate(p.call("scylla", CONN + "decode_response", task, codec,
                                  ref(OWNER, ".features", ".protocol_features"), NONE, False))
    if response is None:
        return "decoding"
    finish(p, response)
    return "decoded"


def redacted(p):
    _, event = p.next()
    require(event[:2] == ("branch", ARG), "missing error classification")
    db = "scylla_cql::frame::response::error::DbError"
    error = ARG
    if event[2] not in ("AuthenticationError", "Unauthorized", "ServerError", "ProtocolError", "Overloaded"):
        code = p.call("scylla_cql_core", db + "::code", ref(ARG), ref(FRAME, "*", ".features", ".protocol_features"))
        error = ("construct", db, "Other", code)
    text = p.core("convert::Into::into", ref("string-literal", "*"))
    p.finish(("return", ("construct", SETUP, "DbError", error, text)))
    return event[2]


def observe_router(p, frame):
    exchange = p.call("scylla", CONN + "perform_authenticate", mut(OWNER), ref(B, "*"))
    pin = p.core("pin::pin_new_unchecked_in_helper", mut(("construct", "std::pin::PinMacroHelper",
                                                         "PinMacroHelper", exchange)))
    out = p.poll(p.call("futures_util", "futures::future::select", C, pin), *yields(frame))
    if out is None:
        return "pending"
    if p.branch(out, "Left", "Right") == "Right":
        mapped = p.core(MAP, at(out, "Right", 0, 0), ("function", "std::convert::From::from"))
        p.finish(("return", mapped))
        return "exchange"
    failure = at(out, "Left", 0, 0)
    if p.branch(failure, "Ok", "Err") == "Ok":
        finish(p, at(failure, "Ok", 0), "Err")
        return "router-error"
    error = p.core("convert::Into::into", ("construct", "errors::BrokenConnectionErrorKind", "ChannelError"))
    finish(p, ("construct", "errors::ConnectionError", "BrokenConnection", error), "Err")
    return "closed"


def callback(p, frame):
    start, wire, evaluate, success = yields(frame)
    name = p.core(DEREF, ref(B, "*", ".authenticator_name"))
    provider = at(OWNER, ".config", ".authenticator")
    handler = ("closure", frame["def_path"] + "::{closure#0}")
    if p.branch(provider, "Some", "None") == "None":
        error = p.core("ops::Fn::call", ref(handler), ("tuple", ("construct", SETUP, "MissingAuthentication")))
        finish(p, error, "Err")
        return "missing"

    def mapped(value, index):
        closure = ("closure", frame["def_path"] + "::{closure#" + str(index) + "}", ref(handler))
        return p.propagate(p.core(MAP, value, closure))

    target = p.core(DEREF, ref(provider, "Some", 0))
    future = p.call("scylla", "authentication::AuthenticatorProvider::start_authentication_session",
                    ref(target, "*"), ref(name, "*"))
    out = p.poll(future, start)
    if out is None:
        return "start-pending"
    session = mapped(out, 1)
    if session is None:
        return "start-failed"
    restart = p.events[p.index][0]
    token = at(session, 0)
    reply = p.poll(p.call("scylla", CONN + "authenticate_response", ref(OWNER), token), wire)
    if reply is None:
        return "response-pending"
    value = p.propagate(reply)
    if value is None:
        return "response-failed"
    case = p.branch(value, "AuthChallenge", "AuthSuccess")
    challenge = case == "AuthChallenge"
    field, method = ((".authenticate_message", "evaluate_challenge") if challenge else
                     (".success_message", "success"))
    message = p.core(OPTION, ref(value, case, 0, field))
    future = p.call("scylla", "authentication::AuthenticatorSession::" + method, mut(session, 1, "*"), message)
    out = p.poll(future, evaluate if challenge else success)
    if out is None:
        return method + "-pending"
    reply = mapped(out, 2 if challenge else 3)
    if reply is None:
        return method + "-failed"
    if challenge:
        require(p.index == len(p.events) and p.path["restart"] == restart and p.path["changed"] == ((token, reply),),
                "challenge must update only the next response and preserve the session")
        return "again"
    finish(p, ("tuple",))
    return "confirmed"


REPLIES = {"get_options": {"Supported"}, "startup": {"Ready", "Authenticate"},
           "authenticate_response": {"AuthChallenge", "AuthSuccess"}, "register": {"Ready"}}
MESSAGES = {"Error", "Ready", "Authenticate", "Supported", "Result", "Event", "AuthChallenge", "AuthSuccess"}


def protocol(p, frame):
    role = frame["def_path"].split("::")[-2]
    kind = {"get_options": "Options", "startup": "Startup",
            "authenticate_response": "AuthResponse", "register": "Register"}[role]
    if kind == "Options":
        message = at(("promoted", frame["def_hash"], 0), "*")
    else:
        path = "register::Register" if kind == "Register" else kind
        message = ("construct", "scylla_cql::frame::request::" + path, kind, B)
    secret = kind in ("AuthResponse", "Register")
    sender, flags = ("send_sensitive_request", (kind == "Register",)) if secret else ("send_request", (False, False, NONE))
    outcome = p.poll(p.call("scylla", CONN + sender, ref(OWNER), ref(message), *flags), *yields(frame))
    if outcome is None:
        return "pending"

    def fail(reason):
        handler = ("closure", frame["def_path"] + "::{closure#0}")
        error = p.core("ops::Fn::call", ref(handler), ("tuple", reason))
        finish(p, error, "Err")

    if p.branch(outcome, "Ok", "Err") == "Err":
        error = at(outcome, "Err", 0)
        tag = p.branch(error, "UnableToAllocStreamId", "CqlRequestSerialization", "BrokenConnection",
                       "BodyExtensionsParseError", "CqlResponseParseError")
        if tag == "UnableToAllocStreamId":
            fail(("construct", SETUP, tag))
            return tag
        payload = at(error, tag, 0)
        if tag == "CqlResponseParseError":
            tag = p.branch(payload, *("Cql" + name + "ParseError" for name in MESSAGES - {"Ready"}))
            allowed = {"Cql" + name + "ParseError" for name in REPLIES[role] | {"Error"}}
            if tag not in allowed:
                unexpected = p.call("scylla_cql_core",
                                    "scylla_cql::frame::frame_errors::CqlResponseParseError::to_response_kind",
                                    ref(payload))
                fail(("construct", SETUP, "UnexpectedResponse", unexpected))
                return tag
            payload = at(payload, tag, 0)
        fail(p.core("convert::Into::into", payload))
        return tag
    body = at(outcome, "Ok", 0, ".response")
    tag = p.branch(body, *MESSAGES)
    payload = at(body, tag, 0)
    if tag == "Error":
        error = at(payload, ".error")
        fail(p.call("scylla", CONN + "redacted_setup_error", ref(OWNER), error) if secret else
             ("construct", SETUP, "DbError", error, at(payload, ".reason")))
    elif tag not in REPLIES[role]:
        unexpected = p.call("scylla_cql", "scylla_cql::frame::response::Response::to_response_kind", ref(body))
        fail(("construct", SETUP, "UnexpectedResponse", unexpected))
    elif kind == "Options":
        finish(p, payload)
    elif kind == "Register":
        finish(p, ("tuple",))
    else:
        wrapper = "NonErrorStartupResponse" if kind == "Startup" else "NonErrorAuthResponse"
        fields = () if tag == "Ready" else (payload,)
        finish(p, ("construct", "response::request_response::" + wrapper, tag, *fields))
    return tag


def negotiate(p, frame, supported, connection):
    # Only the finite, synchronous option/feature calculation lies between
    # these calls. The framing suite independently checks compression offer,
    # branch polarity, publication and the insertion of the exact codec.
    features = "scylla_cql::frame::protocol_features::ProtocolFeatures::"
    options, parsed = None, None
    assigned = extensions = identity = False
    inserted = 0
    while p.index < len(p.events):
        i, event = p.events[p.index]
        if event[:3] == ("call", "scylla", CONN + "startup"):
            break
        p.index += 1
        if event[0] == "branch":
            continue
        require(event[0] == "call", "unexpected effect during negotiation")
        _, crate, method, *args = event
        if method == features + "parse_from_supported":
            require(parsed is None and args == [ref(supported, ".options")], "wrong SUPPORTED values")
            parsed = result(i)
        elif method == CONN + "set_features":
            require(not assigned and parsed is not None and args[0] == mut(connection)
                    and args[1][:3] == ("construct", NET + "ConnectionFeatures", "ConnectionFeatures")
                    and args[1][5] == parsed, "wrong negotiated features")
            assigned = True
        elif method == "std::collections::HashMap::<K, V>::new":
            require(assigned and options is None, "unexpected options map")
            options = result(i)
        elif method == features + "add_startup_options":
            require(args == [ref(parsed), mut(options)] and not extensions, "wrong extension options")
            extensions = True
        elif method == NET + "<impl client::self_identity::SelfIdentity<'id>>::add_startup_options":
            require(args == [ref(C, "*", ".identity"), mut(options)] and not identity, "identity not selected")
            identity = True
        elif method.endswith("HashMap::<K, V, S, A>::insert"):
            require(args[0] == mut(options), "different options map")
            inserted += 1
        else:
            require(crate in ("tracing_core", "tracing", "core", "uuid") or method in (
                "std::collections::HashMap::<K, V, S, A>::remove", "std::sync::OnceLock::<T>::set",
                NET + "HostConnectionConfig::is_tls", CONN + "is_to_scylladb",
                "client::driver_config::DriverConfigReporter::report", "scylla_cql::frame::Compression::as_str",
            ), "unexpected negotiation call: " + method)
    require(assigned and extensions and identity and inserted >= 2, "incomplete startup options")
    return options


def opening(p, frame):
    translate_wait, dial_wait, options_wait, startup_wait, auth_wait, register_wait = yields(frame)

    def check(site, method, *operands):
        out = p.poll(p.call("scylla", NET + method, *operands), site)
        if out is None:
            return None
        return p.propagate(out)

    def stopped(stage):
        if p.path["returned"] and stage not in ("translation", "dial"):
            drops = [e for e in p.path["events"] if e[0] == "drop-site" and e[2] == CONN[:-2]]
            require(len(drops) == 1, "missing connection drop on setup error")
        return stage + ("-error" if p.path["returned"] else "-pending")

    translator = p.core(OPTION, ref(C, "*", ".address_translator"))
    addr = check(translate_wait, "maybe_translated_addr", ref(OWNER), translator)
    if addr is None:
        return stopped("translation")
    pair = check(dial_wait, "Connection::new", addr, B, p.core(CLONE, ref(C, "*")))
    if pair is None:
        return stopped("dial")
    connection, errors = at(pair, 0), at(pair, 1)
    supported = check(options_wait, "Connection::get_options", ref(connection))
    if supported is None:
        return stopped("options")
    options = negotiate(p, frame, supported, connection)
    reply = check(startup_wait, "Connection::startup", ref(connection), options)
    if reply is None:
        return stopped("startup")
    kind = p.branch(reply, "Ready", "Authenticate")
    if kind == "Authenticate":
        if check(auth_wait, "Connection::authenticate_while_live", mut(connection),
                 ref(reply, kind, 0), mut(errors)) is None:
            return stopped("authentication")
    events = at(connection, ".config", ".event_sender")
    subscription = p.branch(events, "Some", "None")
    if subscription == "Some":
        types = p.core(CLONE, ref(events, "Some", 0, 1))
        if check(register_wait, "Connection::register", ref(connection), types) is None:
            return stopped("register")
    out = p.call("scylla", NET + "finish_setup", connection, errors)
    p.finish(("return", out))
    return kind + "-" + subscription


def spawn(p, frame):
    guard = ("construct", NET + "RouterGuard", "RouterGuard", E, C)
    config = p.call("scylla", NET + "RouterConfig::new", ref(A))
    router = p.call("scylla", CONN + "router", config, B, guard, D, F)
    task = p.call("scylla", "utils::background_tasks::BackgroundTasks::spawn", ref(A, ".background_tasks"), router)
    p.finish(("return", task))
    return "spawn"


def cleanup(frame):
    # Rustc can share one drop tail between suspension variants. Compare
    # saved-local identities, not the per-variant field numbers.
    paths = _await_paths(frame, direct_drop=False)
    require(paths["status"] == "linked", "unlinked resume in " + frame["def_path"])
    graph, layout = frame["drop_blocks"], frame["layout"]["variants"]
    owners = {CONN[:-2], "std::boxed::Box<dyn authentication::AuthenticatorSession>",
              "tokio::sync::oneshot::Receiver<errors::ConnectionError>"}
    for state, link in zip(paths["states"], link_states(frame)["states"], strict=True):
        pc, drops, seen = link["drop_entry"], [], set()
        variant = link["variant"]
        while pc not in seen:
            seen.add(pc)
            block = graph[pc]
            require(not block["cleanup"], "unwind during cancellation")
            if block["kind"] == "goto":
                pc, = block["successors"]
            elif block["kind"] == "drop":
                name = block["drop_type"]
                require(block["local"] == 1 and block["normal"] in block["successors"], "different drop place")
                slot = layout[block["variant"]][block["field"]]
                require(slot in layout[variant] and frame["layout"]["saved"][slot]["type"] == name and slot not in [s for s, _ in drops], "unknown or duplicate drop")
                drops.append((slot, name))
                pc = block["normal"]
            else:
                break
        pin = state["pin"]
        if pin["needs_drop"]:
            slot = layout[variant][pin["field"]]
            require(drops[:1] == [(slot, pin["type"])], "lost pending child")
        for index in layout[variant]:
            local = frame["layout"]["saved"][index]
            if local["type"] in owners:
                require((index, local["type"]) in drops, "lost saved owner")
        # Remaining conditional drop flags on transport setup are covered
        # by the Rust move/drop contract, not assumed unconditional.
        require(block["kind"] == "return" or block["kind"] == "switch" and
                frame["def_path"] in {CONN + "new::{closure#0}", CONN + "run_router::{closure#0}"},
                "unexpected cancellation tail")
        state.update(drops=drops, conditional_tail=block["kind"] == "switch")
    return paths


def row(path):
    # Read gates from observed Try branches independently of the actual
    # terminal constructor. A pending poll and a challenge backedge are
    # separate outcomes, neither counts as a successful return.
    checks = []
    for event in path["events"]:
        if event[0] == "branch" and event[2] in ("Continue", "Break", "Pending"):
            checks.append({"Continue": "passed", "Break": "denied", "Pending": "pending"}[event[2]])
    last = path["events"][-1]
    if "restart" in path:
        end = "repeat"
    elif last[0] == "suspend":
        end = "paused"
    elif last[1][:3] == ("construct", RESULT, "Ok") or (
            last[1][0] == "result" and path["events"][last[1][1]][2] == NET + "finish_setup"):
        # The latter reaches the checked final gate, not yet publication.
        end = "completed"
    else:
        end = "rejected"
    if any(e[:3] == ("call", "scylla", NET + "stream_slots::StreamSlots::closed_error") for e in path["events"]):
        state, = [e[2] for e in path["events"] if e[0] == "branch"]
        checks.append("denied" if state == "Some" else "passed")
    return tuple(checks), end


def inspect(name, graph, features):
    async_fn = name in STEPS
    check, count = (STEPS if async_fn else SYNC)[name]
    if count is None:
        ssl, rust = "openssl-010" in features, "rustls-023" in features
        count = 3 + 5 * ssl + 4 * rust if async_fn else 4 * ssl + rust
    if name == HOST:
        closure, = graph["closures"]
        path, = trace_effects(closure["effects"])["paths"]
        call = ("call", "scylla", TLS + "TlsProvider::make_tls_config", ref(ARG, "*"), ref(A, "*"))
        require(closure["def_path"] == HOST + "::{closure#0}"
                and path["events"] == (call, ("return", result(0))), "wrong host TLS selection")
    trace = trace_poll_paths(graph, budget=1_000_000) if async_fn else trace_effects(graph)
    require(trace["status"] == "observed", "missing normal paths at " + name)
    routes, rows = Counter(), set()
    for raw in trace["paths"]:
        p = Path(raw)
        if async_fn:
            route = check(p, graph, features) if check == transport else check(p, graph)
        else:
            if name not in (TRACK, LOCK_REGISTRY, NET + "finish_setup"):
                p.events = [(i, e) for i, e in p.events if e[0] != "drop"]
            route = check(p)
        routes[route] += 1
        if check in (opening, callback, transport, construct, handoff) and route != "uninhabited":
            checks, observed = row(raw)
            if route == "missing":
                checks = ("denied",)
            rows.add((checks, route == "again", observed))
    require(len(routes) == count, f"incomplete {name}: {routes}")
    evidence = {"routes": dict(routes), "graph": canonical_digest(graph)}
    if async_fn:
        handlers(name, graph)
    if async_fn and check != spawn:
        evidence["resumes"] = cleanup(graph)
    return evidence, rows


def handlers(name, frame):
    """The error path keeps the stage, and drops rather than formats provider text."""
    kinds = {"get_options": "Options", "startup": "Startup", "register": "Register",
             "authenticate_response": "AuthResponse", "perform_authenticate": "AuthResponse"}
    role = name.split("::")[-1]
    if role not in kinds:
        return
    reasons = ["StartAuthSessionError", "AuthChallengeEvaluationError", "AuthFinishError"]
    expected = 4 if role == "perform_authenticate" else 1
    require(len(frame["closures"]) == expected, "wrong error closure count")
    for i, closure in enumerate(frame["closures"]):
        require(closure["def_path"] == frame["def_path"] + "::{closure#" + str(i) + "}"
                and closure["parent_hash"] == frame["def_hash"], "different error handler")
        path, = trace_effects(closure["effects"])["paths"]
        p = Path(path)
        if i:
            message = p.core("convert::Into::into", ref("string-literal", "*"))
            error = ("construct", SETUP, reasons[i - 1], message)
            out = p.core("ops::Fn::call", ref(A, "*"), ("tuple", error))
            require(p.next()[1] == ("drop", ARG), "retained callback diagnostic")
        else:
            kind = ("construct", "scylla_cql::frame::request::CqlRequestKind", kinds[role])
            out = p.call("scylla", "errors::ConnectionSetupRequestError::new", kind, ARG)
        p.finish(("return", out))

HOST = NET + "ConnectionConfig::to_host_connection_config"
TASKS = "utils::background_tasks::"
TRACK = TASKS + "BackgroundTasks::spawn"
LOCK_REGISTRY = TASKS + "BackgroundTasks::lock_registry"
ABORT_GUARD = "tokio_util::task::AbortOnDropHandle::<T>::"


def host_config(p):
    selected = p.core("option::Option::<T>::as_ref", ref(FRAME, "*", ".tls_provider"))
    closure = ("closure", HOST + "::{closure#0}", ref(ARG, "*"))
    tls = p.core("option::Option::<T>::and_then", selected, closure)
    clones = {field: p.core(CLONE, ref(FRAME, "*", "." + field)) for field in (
        "shard_aware_local_port_range", "tcp_socket_options", "timestamp_generator", "authenticator",
        "address_translator", "write_coalescing_delay", "identity", "background_tasks")}
    data = ("construct", NET + "HostConnectionConfig", "HostConnectionConfig",
            at(FRAME, "*", ".local_ip_address"), clones["shard_aware_local_port_range"],
            at(FRAME, "*", ".compression"), clones["tcp_socket_options"], clones["timestamp_generator"],
            tls, at(FRAME, "*", ".connect_timeout"), ("arg", 4), clones["authenticator"],
            clones["address_translator"], clones["write_coalescing_delay"], at(FRAME, "*", ".keepalive_interval"),
            at(FRAME, "*", ".keepalive_timeout"), at(FRAME, "*", ".orphan_lifetime"), ("arg", 3),
            clones["identity"], at(FRAME, "*", ".session_id"), ("arg", 5), clones["background_tasks"])
    p.finish(("return", data))
    return "configured"


def lock_registry(p):
    registry = p.core(DEREF, ref(FRAME, "*", ".registry"))
    lock = p.call("std", "std::sync::Mutex::<T>::lock", ref(registry, "*"))
    recover = ("function", "std::sync::PoisonError::<T>::into_inner")
    guard = p.core("result::Result::<T, E>::unwrap_or_else", lock, recover)
    p.finish(("return", guard))
    return "locked"


def track(p):
    guard = p.call("scylla", LOCK_REGISTRY, ref(FRAME, "*"))
    stopped = p.branch(at(p.core(DEREF, ref(guard)), "*", ".stopped"), True, False)
    if stopped:
        require(p.next()[1] == ("drop", guard) and p.next()[1] == ("drop", ARG), "lost unspawned router")
        handle = NONE
    else:
        task = p.call("tokio_util", "tokio_util::task::TaskTracker::spawn", ref(FRAME, "*", ".tracker"), ARG)
        wrapped = p.call("tokio_util", ABORT_GUARD + "new", task)
        owner = p.core("ops::DerefMut::deref_mut", mut(guard))
        abort = p.call("tokio_util", ABORT_GUARD + "abort_handle", ref(wrapped))
        p.call("scylla", TASKS + "Registry::push", mut(owner, "*"), abort)
        require(p.next()[1] == ("drop", guard), "retained registry lock")
        handle = ("construct", "std::option::Option", "Some", wrapped)
    p.finish(("return", ("construct", TASKS + "TaskHandle", "TaskHandle", handle)))
    return "stopped" if stopped else "tracked"


def configure(p):
    ctx = p.core(CLONE, ref(FRAME, "*", "GlobalContext", 0))
    config = p.call("scylla", TLS + "TlsConfig::new_with_global_context", ctx)
    p.finish(("return", ("construct", "std::option::Option", "Some", config)))
    return "enabled"


def handoff(p):
    router = p.core(DEREF, ref(FRAME, ".router_handle"))
    error = p.call("scylla", NET + "stream_slots::StreamSlots::closed_error", ref(router, "*", ".streams"))
    if p.branch(error, "Some", "None") == "Some":
        require(p.next()[1] == ("drop", ARG) and p.next()[1] == ("drop", FRAME), "unexpected handoff drops")
        finish(p, ("construct", "errors::ConnectionError", "BrokenConnection", at(error, "Some", 0)), "Err")
        return "already-failed"
    finish(p, ("tuple", FRAME, ARG))
    return "published"


STEPS = {
    NET + "open_connection": (opening, 16),
    NET + "maybe_translated_addr": (translate, 5),
    CONN + "new": (dial, 5),
    CONN + "new_with_transport": (construct, 3),
    CONN + "run_router": (transport, None),
    SPAWN: (spawn, 1),
    CONN + "perform_authenticate": (callback, 11),
    CONN + "authenticate_while_live": (observe_router, 4),
    CONN + "send_sensitive_request": (sensitive, 5),
    **{CONN + role: (protocol, 20) for role in REPLIES},
}
SYNC = {
    CONN + "redacted_setup_error": (redacted, 20),
    SSL + "new_ssl": (openssl, 3),
    TLS + "TlsConfig::new_tls": (tls_config, None),
    NET + "finish_setup": (handoff, 2),
    HOST: (host_config, 1),
    LOCK_REGISTRY: (lock_registry, 1),
    TRACK: (track, 2),
    TLS + "TlsProvider::make_tls_config": (configure, 1),
}
