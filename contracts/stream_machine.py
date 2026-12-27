"""Selected dev-layout ABI for the production response await and slot protocol."""

import re

from cpp_contracts.rust_frontend.event_machine import Address, Value
from cpp_contracts.rust_frontend.event_memory import MUTEX, fence, mutex, rmw, unexpected
from cpp_contracts.rust_frontend.event_object import require
from cpp_contracts.rust_frontend.event_paths import Paths, drop_glue, frame_mapping
from request_evidence import MODULE, ROLES

FUTURE = MODULE + "ResponseFuture<'_>"
HANDLE = MODULE + "AllocatedStream<'_>"
SLOT = MODULE + "SlotState"
TRACKER = MODULE + "OrphanageTracker"
TRACKER_GUARD = f"std::sync::MutexGuard<'_, {TRACKER}>"
FREE, WAITING, ORPHAN = 17, 18, 20
GUARD = f"std::sync::MutexGuard<'_, {SLOT}>"
RESULT = "std::result::Result<network::connection::TaskResponse, errors::BrokenConnectionError>"
REQUEST = "scylla_cql::frame::SerializedRequest"
OPTION = f"std::option::Option<{HANDLE}>"
POLL = ROLES["send"] + "::{closure#0}"
ORDER = "std::sync::atomic::Atomic::<u64>::"
NAMES = dict(
    poll=POLL, cancel=drop_glue("{async fn body of " + ROLES["send"] + "()}"),
    destructor=f"<{HANDLE} as std::ops::Drop>::drop", tracking=MODULE + "needs_orphan_tracking",
    guard=drop_glue(GUARD), unlock_value=f"std::mem::drop::<{GUARD}>", release=ROLES["release"],
    child=f"<{FUTURE} as futures::Future>::poll", option=drop_glue(OPTION), future=drop_glue(FUTURE),
    handle=drop_glue(HANDLE), lock=f"std::sync::Mutex::<{SLOT}>::lock", unlock=f"<{GUARD} as std::ops::Drop>::drop",
    fetch_or=ORDER + "fetch_or", fetch_and=ORDER + "fetch_and", fence="std::sync::atomic::fence",
    **{k: ROLES[k] for k in ("claim_bit", "clear_bit", "allocate", "register", "resolve", "shutdown", "clear")},
)
FRAME, CX, OUT = Address("frame"), Address("cx"), Address("out")
STREAMS, IDENT = Address("streams"), Value("id")
PENDING, ERROR, OK = 254, 255, 0
MASK64 = (1 << 64) - 1
# An aligned, non-null representative address for the same boxed slice
# in both functions. Release tests alignment before indexing the slice.
BITMAP, WORDS = 0x1000, 512
ITERATOR = Value("enumerated-bitmap")
WINNER = Value("previous-word-with-low-bit-clear")


def handle(m, addr, live=True):
    m.put(addr, STREAMS if live else 0)
    m.put(addr+8, IDENT, 2)


def owns(m, addr):
    return m.load(addr) == STREAMS and m.load(addr+8, 2) == IDENT


def returned(m):
    m.reg("rax", STREAMS)
    m.reg("rdx", IDENT)


class Stream(Paths):
    def __init__(self, records, frame):
        super().__init__(records)
        self.layout = frame_mapping(frame, records["poll"], records["cancel"])
        self.tag = FRAME + self.layout["tag"]
        before, response = (self.layout["mapping"][i] for i in (3, 4))
        require(response["pin"]["type"] == FUTURE and response["offset"]+16 <= self.layout["size"]
                and before["pin"]["type"].startswith("std::pin::Pin<std::boxed::Box<{async block@"),
                "wrong response await")
        self.saved = FRAME + response["offset"]

    def initialize(self, m, variant):
        m.put(self.tag, variant, 1)
        if variant in (3, 4):
            for offset, value in self.layout["mapping"][variant]["flags"]:
                m.put(FRAME+offset, value, 1)
        if variant == 4:
            handle(m, self.saved)

    def drop(self, role, live):
        events = []

        def call(m, name, arg):
            require(arg("rdi") == self.saved, "wrong drop receiver")
            if role == "handle" and name == NAMES["destructor"]:
                events.append("destroy")
                return
            nested = {"future": "option", "option": "handle"}[role]
            require(name == NAMES[nested], "different drop target")
            events.extend(self.drop(nested, live))

        m = self.machine(role, rdi=self.saved)
        handle(m, self.saved, live)
        m.run(call)
        return events

    def cancel(self, variant, *, panic=False):
        events = []

        def call(m, name, arg):
            if name == NAMES["future"]:
                require(arg("rdi") == self.saved and owns(m, self.saved), "wrong cancelled field")
                events.append("dispose")
                events.extend(self.drop("future", True))
            elif name == drop_glue(REQUEST):
                require(arg("rdi") == FRAME, "wrong cancelled request")
                events.append("request")
            elif name == drop_glue(self.layout["mapping"][3]["pin"]["type"]):
                require(arg("rdi") == FRAME+self.layout["mapping"][3]["offset"], "wrong cancelled box")
                events.append("capacity")
            else:
                unexpected(m, name, arg)
            if panic:
                return "panic"

        m = self.machine("cancel", rdi=FRAME)
        self.initialize(m, variant)
        require(m.run(call) == ("unwind" if panic else "return"), "wrong cancellation return")
        return events

    def child(self, result):
        events = []

        def call(m, name, arg):
            dest, src = arg("rdi"), arg("rsi")
            if name == f"<std::pin::Pin<&mut {FUTURE}> as std::ops::DerefMut>::deref_mut":
                require(m.load(dest) == self.saved, "moved pinned future")
                m.reg("rax", self.saved)
            elif name == f"std::option::Option::<{HANDLE}>::take":
                require(dest == self.saved and owns(m, dest), "take of unowned stream")
                m.put(dest, 0)
                returned(m)
                events.append("take")
            elif name == f"std::option::Option::<{HANDLE}>::expect":
                require(dest == STREAMS and arg("rsi", 2) == IDENT, "expect lost stream")
                returned(m)
            elif name == NAMES["register"]:
                require(owns(m, src) and arg("rdx") == CX, "wrong poll loan or context")
                events.append("check")
                if result == "panic":
                    return "panic"
                m.put(dest+36, result, 1)
            elif name == f"std::task::Poll::<{RESULT}>::is_pending":
                require(m.load(dest+36, 1) == result, "different Poll discriminant")
                m.reg("rax", int(result == PENDING))
            elif name == ROLES["release"]:
                require(dest == STREAMS and arg("rsi", 2) == IDENT, "wrong released handle")
                events.append("release")
            elif name == NAMES["option"]:
                require(dest == self.saved and m.load(dest) == 0, "dropping live stream before restore")
                events.extend(self.drop("option", False))
            elif name == NAMES["handle"]:
                require(owns(m, dest), "wrong unwind handle")
                events.extend(self.drop("handle", True))
            else:
                unexpected(m, name, arg)

        m = self.machine("child", rdi=OUT, rsi=self.saved, rdx=CX)
        handle(m, self.saved)
        exit_kind = m.run(call)
        require(exit_kind == ("unwind" if result == "panic" else "return"), "wrong child exit")
        if exit_kind == "return":
            require(m.load(OUT+36, 1) == result, "wrong child Poll output")
        if owns(m, self.saved):
            events.append("restore")
        else:
            require(m.load(self.saved) == 0, "invalid consumed stream")
        return events

    def poll(self, variant, result):
        events = []

        def call(m, name, arg):
            dest, src = arg("rdi"), arg("rsi")
            if name == f"tokio::sync::mpsc::Sender::<{REQUEST}>::try_reserve":
                require(src == Address("router"), "different sender")
                m.put(dest, 0, 1)
                m.put(dest+8, Address("permit"))
            elif name == ROLES["submit"]:
                require(src == Address("router") and arg("rdx") == Address("permit"), "different submit")
                m.put(dest, MASK64)
                handle(m, dest+8)
                events.append("submit")
            elif name == f"<std::result::Result<{FUTURE}, errors::InternalRequestError> as std::ops::Try>::branch":
                require(m.load(src) == MASK64 and owns(m, src+8), "different submitted stream")
                m.put(dest, m.bytes(src, 24), 24)
            elif name == f"<{FUTURE} as std::future::IntoFuture>::into_future":
                require(dest == STREAMS and arg("rsi", 2) == IDENT, "wrong response move")
                returned(m)
            elif name == NAMES["child"]:
                require(src == self.saved and owns(m, src) and arg("rdx") == CX, "broken resume or pin")
                events.append("poll")
                events.extend(self.child(result))
                if result != PENDING:
                    m.put(self.saved, 0)
                if result == "panic":
                    return "panic"
                m.put(dest+36, result, 1)
            elif name == NAMES["future"]:
                require(dest == self.saved and m.load(dest) == 0, "wrong child destruction")
                events.append("dispose")
                events.extend(self.drop("future", False))
            elif name == f"<{RESULT} as std::ops::Try>::branch":
                require(m.load(src+36, 1) == result, "different completed result")
                m.put(dest, m.bytes(src, 40), 40)
            elif name == ("<std::result::Result<network::connection::TaskResponse, errors::InternalRequestError> "
                          "as std::ops::FromResidual<std::result::Result<std::convert::Infallible, "
                          "errors::BrokenConnectionError>>>::from_residual"):
                events.append("error")
                m.put(dest, 0)
            else:
                unexpected(m, name, arg)

        m = self.machine("poll", rdi=OUT, rsi=FRAME, rdx=CX)
        self.initialize(m, variant)
        m.put(FRAME+24, Address("router"))
        exit_kind = m.run(call)
        require(exit_kind == ("unwind" if result == "panic" else "return"), "wrong poll exit")
        if result == PENDING:
            require(owns(m, self.saved) and m.load(OUT) == MASK64-1, "lost Pending or saved stream")
        elif result != "panic":
            require(m.load(OUT) == (0 if result == ERROR else MASK64), "different result or residual")
        for offset, value in self.layout["mapping"][4]["flags"]:
            require(m.load(FRAME+offset, 1) == value, "wrong drop flag")
        return dict(events=events, tag=m.load(self.tag, 1))

    def release(self):
        calls = []

        def call(m, name, arg):
            require(arg("rdi") == STREAMS and arg("rsi", 2) == IDENT, "different released stream")
            calls.append(name)

        self.machine("release", rdi=STREAMS, rsi=IDENT).run(call)
        require(calls == [f"std::mem::forget::<{HANDLE}>", ROLES["clear"]], "missing bitmap release")

        def reset(m, name, arg):
            if name == ROLES["stream_mask"]:
                require(arg("rdi", 4) == 0, "wrong bit offset")
                m.reg("rax", 1)
            elif name == NAMES["clear_bit"]:
                require(arg("rdi") == BITMAP and arg("rsi") == MASK64-1, "wrong cleared word or mask")
            else:
                unexpected(m, name, arg)
            calls.append(name)

        m = self.machine("clear", rdi=STREAMS, rsi=0)
        m.put(STREAMS, BITMAP)
        m.put(STREAMS+8, WORDS)
        m.run(reset)
        require(calls[2:] == [ROLES["stream_mask"], NAMES["clear_bit"]], "different bitmap operation")

    def guard(self):
        calls = []

        def call(m, name, arg):
            require(m.load(arg("rdi")) == MUTEX, "different lock in guard")
            calls.append(name)

        m = self.machine("guard", rdi=Address("guard"))
        m.put(Address("guard"), MUTEX)
        m.run(call)
        self.machine("unlock_value", rdi=MUTEX, rsi=0).run(call)
        require(calls == [NAMES["unlock"], NAMES["guard"]], "different guard release")

    def slot(self, role, initial, *, waiting=False, closed=False, ready=OK):
        """One selected coordinate. Follow both Waker words through the guarded write."""
        slot, incoming = Address("slot"), Address("frame-data")
        waker = (Address("vtable"), Address("task"))
        previous = (Address("old-vtable"), Address("old-task"))
        closure = Address("error")
        events = []
        seen = []
        state = {"lock": False, "tracker": False, "visits": 0}
        order = []

        def call(m, name, arg):
            dest, src = arg("rdi"), arg("rsi")
            if name == NAMES["lock"]:
                require(src == MUTEX and not state["lock"], "different mutex")
                m.put(dest, 0)
                m.put(dest+8, MUTEX)
                m.put(dest+16, 0, 1)
                state["lock"] = True
                events.append("lock")
            elif name in (f"<{GUARD} as std::ops::DerefMut>::deref_mut", f"<{GUARD} as std::ops::Deref>::deref"):
                require(state["lock"] and m.load(dest) == MUTEX, "unguarded slot")
                m.reg("rax", slot)
            elif name in (NAMES["guard"], NAMES["unlock_value"]):
                receiver = m.load(dest) if name == NAMES["guard"] else dest
                require(state["lock"] and not state["tracker"] and receiver == MUTEX, "different released guard")
                seen.append(m.bytes(slot, 40))
                state["lock"] = False
                events.append("unlock")
            elif name == NAMES["tracking"]:
                require(state["lock"] and dest == slot and m.load(dest+36, 1) == initial, "wrong drop tag")
                check = self.machine("tracking", rdi=slot)
                check.put(slot+36, initial, 1)
                check.run(unexpected)
                m.reg("rax", check.get("rax", 1))
            elif name == f"std::sync::Mutex::<{TRACKER}>::lock":
                require(state["lock"] and not state["tracker"] and src == STREAMS+320, "wrong tracker lock")
                m.put(dest, 0)
                m.put(dest+8, src)
                m.put(dest+16, 0, 1)
                state["tracker"] = True
            elif name == f"<{TRACKER_GUARD} as std::ops::DerefMut>::deref_mut":
                require(state["tracker"] and m.load(dest) == STREAMS+320, "wrong tracker guard")
                m.reg("rax", Address("tracker"))
            elif name in (TRACKER+"::insert", TRACKER+"::remove"):
                require(state["tracker"] and dest == Address("tracker") and arg("rsi", 2) == 0,
                        "unguarded or different orphan")
                events.append(name.split("::")[-1])
            elif name == drop_glue(TRACKER_GUARD):
                require(state["tracker"] and m.load(dest) == STREAMS+320, "wrong tracker release")
                state["tracker"] = False
            elif name == MODULE+"StreamSlots::notify_orphan":
                require(not state["lock"] and dest == STREAMS, "wrong or locked orphan notification")
                events.append("notify")
            elif name == NAMES["clear"]:
                require(not state["lock"] and dest == STREAMS and arg("rsi", 2) == 0, "wrong or locked clear")
                events.append("clear")
            elif name == ROLES["slot"]:
                require(dest == STREAMS and arg("rsi", 2) == 0, "wrong stream")
                m.reg("rax", MUTEX)
                events.append("slot")
            elif name == f"std::mem::take::<{SLOT}>":
                require(src == slot and state["lock"], "unguarded take")
                m.put(dest, m.bytes(slot, 40), 40)
                m.put(slot+36, FREE, 1)
                events.append("extract")
            elif name == "std::task::Context::<'_>::waker":
                require(dest == CX and state["lock"], "obsolete Context")
                m.reg("rax", Address("context-waker"))
            elif name == "<std::task::Waker as std::clone::Clone>::clone":
                require(dest == Address("context-waker") and state["lock"], "wrong clone source")
                m.reg("rax", waker[0])
                m.reg("rdx", waker[1])
                events.append("clone")
            elif name == "<std::task::Waker as std::clone::Clone>::clone_from":
                require((dest, src) == (slot, Address("context-waker")) and state["lock"], "wrong replacement")
                require((m.load(dest), m.load(dest+8)) == previous, "wrong old waker")
                m.put(dest, waker[0])
                m.put(dest+8, waker[1])
                events.append("replace")
            elif re.fullmatch(r"_RINvNtCs\w+_4core3ptr9drop_glueINtNtB4_6option6OptionNtNtNtB4_4task4wake5WakerEECs\w+", name):
                require(dest == slot and m.load(slot) == 0 and state["lock"], "dropping a live registration")
            elif re.fullmatch(r"_RNvMNtCs\w+_4core6optionINtB2_6OptionNtNtNtB4_4task4wake5WakerE4takeCs\w+", name):
                require(dest == slot and state["lock"], "wrong shutdown waker")
                m.reg("rax", m.load(slot))
                m.reg("rdx", m.load(slot+8))
                m.put(slot, 0)
                events.append("extract")
            elif name == "std::task::Waker::wake":
                require((dest, src) == waker and not state["lock"], "wrong or locked wake")
                events.append("wake")
            elif name == drop_glue("network::connection::TaskResponse"):
                require(dest == incoming and initial != 18 and not state["lock"], "wrong duplicate drop")
            elif name == drop_glue(SLOT):
                if role == "resolve" and initial == ORPHAN and dest.region == "stack":
                    require(m.load(dest+36, 1) == ORPHAN, "dropping a different extracted value")
                    return
                require(dest == slot and state["lock"], "unguarded slot drop")
                if role == "destructor":
                    require(m.bytes(dest, 40) == original, "dropping different slot contents")
                    events.append("discard")
                else:
                    require(m.load(dest+36, 1) == FREE or (m.load(dest+36, 1) == WAITING and m.load(dest) == 0),
                            "unexpected slot drop")
            elif name == ROLES["locate"]:
                require(arg("rdi", 2) == 0, "wrong resolver id")
                m.reg("rax", 0)
                m.reg("rdx", 0)
            elif name == f"std::sync::OnceLock::<std::boxed::Box<[std::sync::Mutex<{SLOT}>]>>::get":
                require(dest == STREAMS+80, "wrong segment")
                m.reg("rax", Address("segment"))
            elif name.startswith(f"std::option::Option::<&std::boxed::Box<[std::sync::Mutex<{SLOT}>]>>::map::<"):
                require(dest == Address("segment") and m.load(src) == 0, "different segment offset")
                m.reg("rax", MUTEX)
            elif name.startswith("std::sync::OnceLock::<errors::BrokenConnectionError>::get_or_init::<"):
                require(dest == STREAMS+400, "wrong closure location")
                m.reg("rax", closure)
                events.append("close")
            elif name == "std::sync::OnceLock::<errors::BrokenConnectionError>::get":
                require(dest == STREAMS+400 and state["lock"], "unguarded closure observation")
                m.reg("rax", closure if closed else 0)
                events.append("observe")
            elif name == "<errors::BrokenConnectionError as std::clone::Clone>::clone":
                require(dest == closure, "wrong error")
                m.reg("rax", Address("error-vtable"))
                m.reg("rdx", Address("error-data"))
            elif name == NAMES["fence"]:
                order.append(arg("rdi", 1))
                fence(self.machine, order[-1])
                events.append("fence")
            elif role == "shutdown" and name == ROLES["keyspace_close"]:
                require(dest == STREAMS+16 and events == ["close", "fence"] and not state.get("admission_closed"),
                        "wrong keyspace shutdown")
                state["admission_closed"] = True
            elif role == "shutdown" and name.startswith("core::slice::<impl [std::sync::OnceLock<"):
                require(dest == STREAMS+80 and src == 10 and state.get("admission_closed"), "wrong segment array")
                events.append("scan")
            elif role == "shutdown" and name.startswith("<std::iter::FlatMap") and name.endswith("::next"):
                require(state["visits"] == 0, "repeated iterator step")
                state["visits"] += 1
                m.reg("rax", MUTEX)
            elif role == "shutdown" and any(k in name for k in ("::filter_map::<", "::flat_map::<", "::into_iter")):
                require(name.startswith("<std::") and "OnceLock" in name and "SlotState" in name, "wrong scan")
            elif role == "allocate" and name.endswith(("::iter", "::enumerate", "::into_iter", "::next")):
                require("Atomic<u64>" in name, "wrong bitmap iterator")
                if name.endswith("::iter"):
                    require(dest == BITMAP and src == WORDS, "different bitmap slice")
                    m.reg("rax", BITMAP)
                    m.reg("rdx", BITMAP + 8*WORDS)
                elif name.endswith("::enumerate"):
                    require(src == BITMAP and arg("rdx") == BITMAP + 8*WORDS, "wrong bitmap bounds")
                    m.put(dest, ITERATOR, 24)
                elif name.endswith("::into_iter"):
                    require(m.load(src, 24) == ITERATOR, "different enumeration")
                    m.put(dest, ITERATOR, 24)
                else:
                    require(m.load(dest, 24) == ITERATOR and not state["visits"], "wrong first word")
                    state["visits"] += 1
                    m.reg("rax", 0)
                    m.reg("rdx", BITMAP)
            elif name == ORDER+"load":
                require(dest == BITMAP and arg("rsi", 1) == 0, "wrong scan ordering")
                m.reg("rax", 0)
            elif name == ROLES["stream_mask"]:
                require(arg("rdi", 4) == 0, "wrong bitmap offset")
                m.reg("rax", 1)
            elif name == NAMES["claim_bit"]:
                require(dest == BITMAP and src == 1, "wrong claim bit")
                m.reg("rax", WINNER)
                events.append("claim")
            elif name == ROLES["won_claim"]:
                require(dest == WINNER and src == 1, "wrong returned bitmap word")
                m.reg("rax", 1)
            elif name == ROLES["stream_id"]:
                require(dest == 0 and arg("rsi", 4) == 0, "wrong id")
                m.reg("rax", 0)
            else:
                unexpected(m, name, arg)

        if role == "destructor":
            m = self.machine(role, rdi=FRAME)
            m.put(FRAME, STREAMS)
            m.put(FRAME+8, 0, 2)
        elif role == "register":
            m = self.machine(role, rdi=OUT, rsi=FRAME, rdx=CX)
            m.put(FRAME, STREAMS)
            m.put(FRAME+8, 0, 2)
        else:
            m = self.machine(role, rdi=STREAMS, rsi=0, rdx=incoming)
        if role == "allocate":
            m.put(STREAMS, BITMAP)
            m.put(STREAMS+8, WORDS)
        m.put(slot, Value("first"), 40)
        m.put(incoming, Value("response"), 40)
        m.put(slot+36, initial, 1)
        m.put(incoming+36, ready, 1)
        m.put(slot, (previous if role == "register" else waker)[0] if waiting else 0)
        m.put(slot+8, (previous if role == "register" else waker)[1])
        original = m.bytes(slot, 40)
        def authorize(addr, size, writing):
            if addr.region == slot.region:
                require(state["lock"] and 0 <= addr.offset <= 40-size, "unlocked or foreign slot access")
            elif writing:
                require(addr.region in ("stack", "out"), "unexpected write in critical section")

        m.access = authorize
        if role == "shutdown":
            next_site, = [i.offset for i in m.code.values() if i.relocation and i.relocation.symbol_name
                          and m.record["calls"][i.relocation.symbol_name.removeprefix(".text.")].endswith("::next")]
            require(m.run(call, until=next_site) == "boundary", "unreachable scan")
            # A scan contracts one finite iteration. A new call to next is
            # another source transition, including on the no-wake branch.
            prior, = [i.offset for i in m.code.values() if i.next_offset == next_site]
            require(m.run(call, start=next_site, until=prior) == "boundary", "did not return to iterator")
            require(state["visits"] == 1, "no selected slot")
        else:
            m.run(call)
        m.access = None
        published, = seen
        require(m.bytes(slot, 40) == published, "slot changed after unlock")
        if role == "register":
            if initial == WAITING:
                require(m.load(OUT+36, 1) == PENDING and (m.load(slot), m.load(slot+8)) == waker
                        and m.load(slot+36, 1) == WAITING, "wrong Pending or stored waker")
            else:
                require(m.load(OUT+36, 1) == initial and m.load(slot+36, 1) == FREE, "wrong resolved result")
        elif role == "allocate":
            require(state["visits"] == 1 and m.get("rax") == STREAMS and m.get("rdx", 2) == 0,
                    "wrong allocated handle")
            require(m.load(slot+36, 1) == (ERROR if closed else WAITING) and (closed or m.load(slot) == 0),
                    "wrong registration result")
        elif role == "destructor":
            require(m.load(slot+36, 1) == (ORPHAN if initial == WAITING else FREE), "wrong cancellation tag")
        elif initial == ORPHAN and role == "resolve":
            require(m.load(slot+36, 1) == FREE, "missing late response reset")
        elif initial != WAITING:
            require(m.bytes(slot, 40) == original, "replaced the first publication")
        else:
            require(m.load(slot+36, 1) == (ready if role == "resolve" else ERROR), "wrong publication")
            if role == "resolve":
                require(m.bytes(slot, 40) == m.bytes(incoming, 40), "changed response payload")
        if role == "resolve":
            require(m.get("rax", 1) == int(initial in (WAITING, ORPHAN)), "wrong resolution status")
        return dict(events=events, order=order)

    def evidence(self, orders):
        self.guard()
        self.release()
        cases = dict(
            claim=rmw(self.machine, "claim_bit", "or", 2), clear=rmw(self.machine, "clear_bit", "and", 1),
            mutex=[mutex(self.machine, busy) for busy in (False, True)],
            orders=orders, resume=self.layout["mapping"][4]["pin"]["variant"],
            cancel=[self.cancel(i) for i in range(5)] + [self.cancel(4, panic=True)],
            poll=[{label: self.poll(i, value) for label, value in (
                ("pending", PENDING), ("success", OK), ("failed", ERROR), ("panicked", "panic"),
            )} for i in (0, 4)],
            register=[self.slot("register", WAITING, waiting=w) for w in (False, True)],
            receive=[self.slot("register", result) for result in (OK, ERROR)],
            install=[self.slot("allocate", FREE, closed=w) for w in (False, True)],
            resolve=[self.slot("resolve", WAITING, waiting=w) for w in (False, True)],
            shutdown=[self.slot("shutdown", WAITING, waiting=w) for w in (False, True)],
            abandon=[self.slot("destructor", WAITING, waiting=w) for w in (False, True)],
            discard=[self.slot("destructor", result) for result in (OK, ERROR)],
            retire=self.slot("resolve", ORPHAN), orphanShutdown=self.slot("shutdown", ORPHAN),
            lateReply=[self.slot("resolve", result) for result in (OK, ERROR)],
            lateShutdown=[self.slot("shutdown", result) for result in (OK, ERROR)],
        )
        cases["sc"] = {side: all(row["order"] == [4] for row in cases[side]) for side in ("install", "shutdown")}
        require(all(row["order"] == [4] for row in [*cases["lateShutdown"], cases["orphanShutdown"]]), "different shutdown fence")
        # Every non-error result carries its opcode here. Check the full
        # valid range including unused values between the enum variants.
        for opcode in range(1, 17):
            require(all(self.poll(i, opcode) == row["success"] for i, row in zip((0, 4), cases["poll"]))
                    and self.slot("register", opcode) == cases["receive"][0]
                    and self.slot("resolve", opcode) == cases["lateReply"][0]
                    and self.slot("shutdown", opcode) == cases["lateShutdown"][0]
                    and self.slot("destructor", opcode) == cases["discard"][0]
                    and all(self.slot("resolve", WAITING, waiting=w, ready=opcode) == cases["resolve"][int(w)]
                            for w in (False, True)), "nonuniform TaskResponse variant")
        return cases


PREMISES = [
    "The pinned Rust compiler supplies valid MIR, monomorphizations, symbol identities, frame layouts and ABI. "
    "The trusted adapters interpret bytes, relocations, Rust niches, LSDA and library summaries faithfully.",
    "x86-64 Linux baseline with aligned, live, disjoint stack, heap and red zone. PC-relative relocations "
    "resolve as emitted. Rust personality dispatches action-zero cleanups. No foreign exception or double panic.",
    "Ordinary Rust and x86 memory rules. OnceLock is monotone. Atomic u32 compare-exchange and futex imports "
    "honor their contracts. A contender gets CPU time and a finite number of interfering word changes per RMW.",
    "The checked call to KeyspaceOrder::close returns normally without reentry or changes to slot storage. "
    "Its internal semaphore and table operations are outside the selected machine paths.",
    "Direct permit, successful submit and one live generation of stream zero. The first relaxed sample "
    "is zero. The winning RMW observes a clear low bit. The boxed bitmap uses an aligned representative "
    "address. No stale frame or ID reuse. The selected scan and slot lookup designate the same mutex.",
    "Poll, resume and cancellation are serialized on a stable frame. Normal library calls, callbacks and "
    "destructors terminate without reentry or poisoning. The exceptional cases concern cleanup invocation "
    "after a child poll panic or cancellation drop panic, with terminating cleanup.",
    "A resolver sees Waiting, an existing publication or the orphan from cancellation. "
    "The TaskResponse opcode is in 0..=16. Error and Pending use 255 and 254. "
    "Ownership and notification are checked. Response decoding is outside the proof.",
]


def derive():
    from cpp_contracts.rust_frontend import extract_rust_shared_input
    from cpp_contracts.rust_frontend.event_object import observe
    from cpp_contracts.rust_frontend.inventory import inventory_from_bundle
    from cpp_contracts.rust_frontend.refinement import rust_source
    from cpp_contracts.verification.check import file_hash
    from request_evidence import ROOT, inspect_request, selected
    from request_refinement import _waker

    target = ROOT / "build/stream-target"
    bundle = extract_rust_shared_input(ROOT / "Cargo.toml", package="scylla", profile="dev",
                                       include_uncontracted=True, codegen=True, event_instances=True,
                                       target_dir=target)
    inventory = inventory_from_bundle(bundle)
    source = inspect_request(inventory)
    units = selected(inventory)
    frame, = [f for f in units["send"]["source_receipt"]["coroutines"] if f["def_path"] == POLL]
    records = observe(bundle, target, NAMES)
    bound = {}
    for role in ("destructor", "tracking"):
        unit, = [u for u in inventory["profiles"][0]["definitions"]
                 if u["source_receipt"]["def_path"] == NAMES[role]]
        bound[role] = rust_source(inventory, unit)
        require(bound[role]["def_hash"] == records[role]["def_hash"], "wrong destructor instance " + role)
    for role in ("claim_bit", "clear_bit", "register", "release", "resolve", "shutdown", "clear", "allocate", "poll"):
        bound[role] = rust_source(inventory, units[role])
        machine_role = "child" if role == "poll" else role
        require(bound[role]["def_hash"] == records[machine_role]["def_hash"], "wrong machine instance " + role)
    adapter = {name: file_hash(ROOT / "contracts" / (name + ".py")) for name in (
        "keyspace_evidence", "request_evidence", "request_refinement", "async_paths", "ownership", "slot_layout", "slot_loops",
        "synchronization", "stream_machine")}
    graph = _waker(inventory, units, frame, adapter)
    stream = Stream(records, frame)
    facts = stream.evidence(source["orders"])
    return dict(records=records, frame=frame, sources=bound, layout=stream.layout, runs=stream.runs,
                facts=facts, handoff=graph, premises=PREMISES, checks=source["checks"])


if __name__ == "__main__":
    import argparse
    from pathlib import Path
    from cpp_contracts.verification.events import verify_events
    from scalar_preservation import TOOLS

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--verifier", type=Path, required=True)
    args = parser.parse_args()
    verify_events(derive, args.verifier / "environment/toolchain.lock.json", args.output, TOOLS)
    print("Checked selected dev stream events, response cancellation and fair repoll in both kernels.")
