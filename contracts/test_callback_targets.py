"""Reject semantic mutations before any kernel replay or digest comparison."""

from copy import deepcopy

from async_paths import require


def controls(profile, observations, run, frame, inner, fiber, method, selected, calls):
    from callback_targets import dispatch, handler, registration

    defs = profile["definitions"]
    rejected = {}

    def reject(reason, check):
        try:
            check()
        except ValueError as error:
            require(reason in str(error), f"unexpected callback rejection {error}")
            rejected[reason] = str(error)
            return
        raise AssertionError("accepted " + reason)

    # Add a new same-signature registration to an existing call path.
    owner = calls[0]["owner"]
    edited = deepcopy(defs[owner])
    extra = deepcopy(calls[0]["site"])
    extra["block"] = max(c["block"] for c in edited["boundaries"]["calls"]) + 1
    extra["pointers"][0]["reified"]["id"] = "unreviewed"
    edited["boundaries"]["calls"].append(extra)
    changed = dict(profile, definitions={**defs, owner: edited})
    reject("unexpected timeout registration", lambda: registration(changed, run))

    edited["boundaries"]["calls"].pop()
    replacement = next(c for c in edited["boundaries"]["calls"] if c.get("target") == run)
    replacement["pointers"][0]["reified"]["id"] = "unreviewed"
    reject("unchecked timeout target", lambda: registration(changed, run))

    env = deepcopy(observations[inner])
    env["environments"][0]["borrows"][1]["variant_field"][1] += 1
    reject("changed timeout capture origins",
           lambda: handler(profile, run, frame, inner, {**observations, inner: env}))

    other = next(key for key, row in defs.items() if row["implements"] == method and key != selected)
    reject("unchecked retry override", lambda: dispatch(defs, fiber, method, other))
    bad_policy = deepcopy(defs[selected])
    bad_policy["boundaries"]["callback"]["program"][0]["value"]["variant"] = "IgnoreWriteError"
    reject("wrong fallthrough decision", lambda: dispatch({**defs, selected: bad_policy}, fiber, method, selected))
    return rejected
