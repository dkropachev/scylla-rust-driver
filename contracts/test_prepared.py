"""Change selected compiler graphs after freshness checks. Require rejection."""

from copy import deepcopy

from keyspace_evidence import ORDERED, inspect_order
from prepared_evidence import (
    ADMIT, BATCH, COLUMN, CONNECTION, EXEC, LOOKUP, MAP, MATCH, PARAMS, PREP,
    PUBLISH, RAW, RECOVER, ROTATE, ROW, SESSION, binding, cache, comparison, decoding, dispatch,
    members, metadata, prepare, publication, recovery,
)


def controls(units):
    failures = {}

    def reject(label, checker, name, mutation):
        changed = deepcopy(units[name])
        mutation(changed)
        try:
            checker({**units, name: changed})
        except ValueError as exc:
            failures[label] = str(exc)
            return
        raise AssertionError("accepted " + label)

    def switch(label, checker, name, method, substitute, index=0):
        def mutation(u):
            blocks = (u["coroutines"] or [u["effects"]])[0]["blocks"]
            call = [b for b in blocks if b.get("callee") == method][index]
            call["callee"] = substitute
        reject(label, checker, name, mutation)

    def change_field(old, new):
        def change(x):
            if isinstance(x, dict):
                for value in x.values():
                    change(value)
            if isinstance(x, list):
                for i, value in enumerate(x):
                    if value == old:
                        x[i] = new
                    else:
                        change(value)
        return change

    def order(u):
        inspect_order({role: u[name] for role, name in ORDERED.items()})

    def publish(u):
        return publication(u[PUBLISH]["effects"])

    def matches(u):
        return comparison(u[MATCH]["effects"])

    def execute(u):
        return dispatch(u, EXEC)

    reject("omit-query", cache, LOOKUP, change_field(".contents", ".other"))
    reject("stale-generation", cache, LOOKUP, change_field(".epoch", ".other"))
    reject("lose-page-config", cache, LOOKUP, change_field(".config", ".other"))
    reject("borrow-evicted", cache, PREP + "make_unconfigured_handle", change_field(".shared", ".other"))
    switch("missed-switch", cache, ROTATE, "arc_swap::ArcSwapAny::<T, S>::store", "skip")
    switch("no-lock", publish, PUBLISH, "std::sync::Mutex::<T>::lock", "skip")
    switch("skip-eviction", publish, PUBLISH, MAP + "remove", "skip")
    switch("replace-unrelated", publish, PUBLISH, MAP + "contains_key", "other")
    switch("wrong-unit", binding, "<()" + ROW, "core::slice::<impl [T]>::is_empty", "nonempty")
    switch("wrong-position", binding, "<(T14, T15)" + ROW, COLUMN, "skip")
    switch("wrong-type", binding, COLUMN, "frame::response::result::ColumnSpec::<'frame>::typ", "other")
    reject("wrong-name", binding, "<std::collections::HashMap<&str, T, S>" + ROW,
           change_field(".columns", ".other"))
    reject("wrong-context", binding, "serialize::row::RowSerializationContext::<'a>::from_prepared",
           change_field(".col_specs", ".other"))
    reject("ignore-specs", matches, MATCH, change_field(".col_specs", ".other"))
    reject("ignore-pk-order", matches, MATCH, change_field(".sequence", ".index"))
    switch("wrong-semaphore", order, ORDERED["keyspace_acquire"], "tokio::sync::Semaphore::acquire_many_owned",
           "acquire_one")
    switch("unordered-use", order, ORDERED["ordered_use"], ORDERED["ordered_send"], CONNECTION + "send_request")
    switch("skip-transfer", order, ORDERED["ordered_send"], ORDERED["ordered_slots"], "submit")
    switch("drop-access", order, ORDERED["keyspace_register"], "std::collections::HashMap::<K, V, S, A>::insert", "skip")
    switch("retain-access", order, ORDERED["keyspace_received"], "std::collections::HashMap::<K, V, S, A>::remove", "skip")
    switch("open-after-shutdown", order, ORDERED["keyspace_close"], "tokio::sync::Semaphore::close", "skip")
    switch("unordered-prepare", prepare, CONNECTION + "prepare_raw", CONNECTION + "send_keyspace_request",
           CONNECTION + "send_request")
    switch("different-target-layout", prepare, SESSION + "prepare_on_all", MATCH, "ignore")
    switch("skip-id-check", recovery, RECOVER, RAW + "get_id", "skip")
    switch("reuse-old-markers", recovery, RECOVER, MATCH, "ignore")
    switch("keep-old-columns", recovery, RECOVER, PREP + "update_current_result_metadata", "ignore")
    switch("wrong-id", execute, EXEC, PREP + "get_id", "other")
    switch("wrong-error-id", execute, EXEC, "std::cmp::PartialEq::ne", "ignore")
    reject("wrong-bytes", execute, EXEC, change_field(".values", ".other"))
    reject("wrong-snapshot", execute, EXEC, change_field(".cached_metadata", ".other"))
    switch("skip-debit", execute, EXEC, ADMIT, "skip")
    switch("unrelated-batch", lambda u: dispatch(u, BATCH), BATCH, "std::iter::Iterator::find_map", "other")
    reject("wrong-batch-member", lambda u: members(u[BATCH]["coroutines"][0]), BATCH,
           change_field("PreparedStatement", "Query"))
    reject("skip-on-empty", lambda u: metadata(u[PARAMS]), PARAMS,
           lambda u: u["effects"]["blocks"][3]["statements"][-1].update(value=True))
    switch("ignore-full-columns", decoding, "frame::response::result::DeserializedMetadataAndRawRows::deserialize",
           "frame::response::result::self_borrowed_metadata::SelfBorrowedMetadataContainer::make_deserialized_metadata",
           "ignore")
    return failures
