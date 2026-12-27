"""Negative controls for binding and cross-field checks, independent of Cargo."""

from copy import deepcopy
from pathlib import Path
import unittest
from unittest.mock import patch

import public_api as api
from scalar_handoff import compiler_digest


def method(name, signature="fn() -> ()", error=None):
    return {"name": name, "unit": "scylla", "kind": "AssocFn", "async": False,
            "source": {}, "signature": signature, "return_error": error}


def session(name):
    return method("scylla::client::session::Session::" + name)


def query():
    # Deliberately independent of the specification's arm table.
    row = session("query_unpaged")
    row["async"] = True
    row["signature"] = "fn() -> impl futures::Future<Output = std::result::Result<response::query_result::QueryResult, errors::ExecutionError>>"
    row["return_error"] = {
        "name": "scylla::errors::ExecutionError", "non_exhaustive": True,
        "variants": ["BadQuery", "EmptyPlan", "PrepareError", "ConnectionPoolError", "LastAttemptError",
                     "RequestTimeout", "UseKeyspaceError", "SchemaAgreementError", "MetadataError", "SessionShutDown"],
    }
    return row


def check(source, op):
    api.audit({"id": "dev", "roots": ["hash"], "definitions": {"hash": source}},
              {"profile": "dev", "roots": {"hash": op}})


class PublicOperations(unittest.TestCase):
    @patch("scalar_handoff.ROOT", Path("/driver"))
    def test_driver_source_with_embedded_mount_name(self):
        path = "scylla/src/client/driver_config.rs"
        plain = "<workspace>/" + path
        encoded = plain.replace("/driver", "<workspace>")
        for name in (plain, encoded):
            self.assertEqual(compiler_digest({"inputs": {name: "expected"}}, path), "expected")
        for inputs in ({plain: "one", encoded: "two"}, {"<workspace>/elsewhere/driver_config.rs": "other"}):
            with self.assertRaisesRegex(ValueError, "missing or ambiguous scalar source"):
                compiler_digest({"inputs": inputs}, path)

    def test_different_session_with_same_method_needs_own_rule(self):
        with self.assertRaisesRegex(ValueError, "missing qualified selector"):
            api.operation(method("scylla::other::Session::query_unpaged"))

    def test_no_implicit_success_on_changed_result(self):
        changed = query()
        changed.update(return_error=None, signature="fn() -> impl Future<Output = QueryResult>")
        with self.assertRaisesRegex(ValueError, "changed fallibility"):
            api.operation(changed)

    def test_changed_success_keeps_error_enum_but_fails_on_fresh_binding(self):
        for replacement in ("()", "u64", "response::query_result::QueryRowsResult"):
            with self.subTest(replacement=replacement):
                row = query()
                op = api.operation(row)
                row["signature"] = row["signature"].replace("response::query_result::QueryResult", replacement)
                with self.assertRaisesRegex(ValueError, "changed return shape"):
                    api.operation(row)
                # Even if a stale artifact is rewritten to match the compiler,
                # the reviewed success type must still agree.
                op.update(signature=row["signature"], return_shape=api.return_shape(row))
                with self.assertRaisesRegex(ValueError, "changed return shape"):
                    check(row, op)

    def test_return_shape_accounts_for_nested_callbacks_and_feature_roots(self):
        row = method("scylla::client::session::Session::get_metrics",
                     "fn() -> std::sync::Arc<observability::metrics::Metrics>")
        api.operation(row)
        row["signature"] = "fn(impl Fn(usize) -> bool) -> u64"
        self.assertEqual(api.return_shape(row), "u64")
        with self.assertRaisesRegex(ValueError, "changed return shape"):
            api.operation(row)

    def test_arms_are_bound_to_the_operation(self):
        for change in ("remove", "insert", "replace"):
            row = query()
            with self.subTest(change=change):
                if change == "remove":
                    row["return_error"]["variants"].remove("SessionShutDown")
                elif change == "insert":
                    row["return_error"]["variants"].append("NewFailure")
                else:
                    row["return_error"]["name"] = "scylla::errors::PrepareError"
                with self.assertRaisesRegex(ValueError, "variants|error type"):
                    api.operation(row)

    def test_query_frame_and_completion_are_independent(self):
        row = query()
        valid = api.operation(row)
        check(row, valid)
        self.assertEqual(valid["mode"], "future")
        self.assertIn("unpaged QueryResult", valid["success"])
        self.assertIn("IgnoreWriteError", valid["success"])
        self.assertIn("no tracing ID", valid["success"])
        self.assertIn("before validation", valid["transitions"]["keyspace"])
        omitted = deepcopy(valid)
        omitted["effects"].remove("keyspace")
        del omitted["transitions"]["keyspace"]
        with self.assertRaisesRegex(ValueError, "keyspace store"):
            check(row, omitted)
        self.assertIn("before first poll", valid["cancellation"])
        self.assertIn("retirement", valid["cleanup"])
        self.assertTrue({"admission", "attempts", "wire"} <= set(valid["effects"]))
        self.assertTrue({"callbacks", "transport", "scheduling"} <= set(valid["progress_if"]))
        for field in ("requires", "success", "failure", "cancellation", "cleanup", "frame",
                      "progress_if", "effects", "transitions", "errors"):
            with self.subTest(field=field):
                broken = deepcopy(valid)
                broken[field] = type(valid[field])()
                with self.assertRaises(ValueError):
                    check(row, broken)
        for field in ("callbacks", "transport", "scheduling"):
            with self.subTest(premise=field):
                broken = deepcopy(valid)
                broken["progress_if"].remove(field)
                with self.assertRaisesRegex(ValueError, "progress assumption"):
                    check(row, broken)

    def test_hidden_wire_even_with_consistent_transition(self):
        row = session("is_shutdown")
        row["signature"] = "fn() -> bool"
        op = api.operation(row)
        check(row, op)
        op.update(effects=["wire"], transitions={"wire": api.STATE["wire"]},
                  progress_if=["local", "transport"])
        with self.assertRaisesRegex(ValueError, "read-only"):
            check(row, op)

    def test_interrupted_teardown(self):
        for name in ("shutdown", "shutdown_forced", "shutdown_timeout"):
            row = session(name)
            row["async"] = True
            output = "bool" if name == "shutdown_timeout" else "()"
            row["signature"] = f"fn() -> impl futures::Future<Output = {output}>"
            op = api.operation(row)
            self.assertIn("admission stays closed", op["cancellation"])
            self.assertEqual("drain" in op["progress_if"], name == "shutdown")
            self.assertEqual("clock" in op["progress_if"], name == "shutdown_timeout")
            check(row, op)
            if name == "shutdown":
                op["progress_if"].remove("drain")
                with self.assertRaisesRegex(ValueError, "graceful shutdown"):
                    check(row, op)

    def test_connection_effects_and_progress(self):
        methods = ("scylla::client::session::Session::connect",
                   "scylla::client::session_builder::GenericSessionBuilder::<K>::build")
        for method_name in methods:
            with self.subTest(method=method_name):
                row = method(method_name,
                             "fn() -> impl futures::Future<Output = std::result::Result<client::session::Session, errors::NewSessionError>>",
                             {"name": "scylla::errors::NewSessionError", "non_exhaustive": True,
                              "variants": ["FailedToResolveAnyHostname", "EmptyKnownNodesList", "MetadataError",
                                           "UseKeyspaceError", "IllegalConfig"]})
                row["async"] = True
                row["uses"] = [{"kind": "function-item", "detail": "uuid::v4::<impl uuid::Uuid>::new_v4"},
                               {"kind": "call", "detail": "tokio::time::timeout"}]
                op = api.operation(row)
                check(row, op)
                self.assertTrue({"workers", "timer", "rng"} <= set(op["effects"]))
                self.assertTrue({"clock", "rng", "workers", "scheduling"} <= set(op["progress_if"]))
                for effect in ("timer", "rng"):
                    omitted = deepcopy(op)
                    omitted["effects"].remove(effect)
                    del omitted["transitions"][effect]
                    with self.assertRaisesRegex(ValueError, "compiler effects"):
                        check(row, omitted)
                for premise in ("clock", "rng"):
                    omitted = deepcopy(op)
                    omitted["progress_if"].remove(premise)
                    with self.assertRaisesRegex(ValueError, "progress assumption"):
                        check(row, omitted)

    def test_iterators_transfer_only_continuation_work(self):
        for method_name in ("query_iter", "execute_iter", "execute_bound_iter"):
            with self.subTest(method=method_name):
                row = session(method_name)
                row["async"] = True
                row["signature"] = "fn() -> impl futures::Future<Output = std::result::Result<client::pager::QueryPager, errors::PagerExecutionError>>"
                row["return_error"] = {
                    "name": "scylla::errors::PagerExecutionError", "non_exhaustive": True,
                    "variants": ["PrepareError", "SerializationError", "NextPageError", "UseKeyspaceError",
                                 "SchemaAgreementError", "MetadataError", "SessionShutDown"],
                }
                op = api.operation(row)
                check(row, op)
                self.assertTrue({"pager", "workers", "wake"} <= set(op["effects"]))
                self.assertIn("Only if it has a continuation", op["success"])
                self.assertIn("aborts that worker without joining", op["cleanup"])
                self.assertIn("before handoff", op["cancellation"])
                self.assertIn("workers", op["progress_if"])

    def test_nested_worker_is_not_hidden_by_a_recursive_call(self):
        source = session("is_shutdown")
        source["signature"] = "fn() -> bool"
        source["uses"] = [{"kind": "nested-body", "target": "nested", "detail": "helper"}]
        nested = {"uses": [{"kind": "call", "target": "outer", "detail": source["name"]},
                           {"kind": "call", "detail": "tokio::spawn"}]}
        with self.assertRaisesRegex(ValueError, "compiler effects.*workers"):
            api.audit({"id": "dev", "roots": ["outer"], "definitions": {"outer": source, "nested": nested}},
                      {"profile": "dev", "roots": {"outer": api.operation(source)}})

    def test_distinct_retry_contracts(self):
        def retry(receiver):
            row = method("scylla::<policies::retry::" + receiver
                         + " as policies::retry::retry_policy::RetrySession>::decide_should_retry",
                         "fn() -> policies::retry::retry_policy::RetryDecision")
            return api.operation(row)

        self.assertIn("DontRetry", retry("fallthrough::FallthroughRetrySession")["success"])
        self.assertIn("Never change consistency", retry("default::DefaultRetrySession")["success"])
        self.assertIn("shared allowance", retry("downgrading_consistency::DowngradingConsistencyRetrySession")["success"])

    def test_deferred_errors(self):
        stream = api.operation(method("scylla::<client::pager::TypedRowStream<RowT> as futures::Stream>::poll_next",
                                      "fn() -> std::task::Poll<std::option::Option<<client::pager::TypedRowStream<RowT> as futures::Stream>::Item>>"))
        self.assertEqual(stream["mode"], "stream")
        self.assertEqual(stream["errors"]["variants"], ["NextPageError", "RowDeserializationError"])
        row = api.operation(method("scylla_cql_core::<deserialize::row::ColumnIterator<'frame, 'metadata> as std::iter::Iterator>::next",
                                   "fn() -> std::option::Option<<deserialize::row::ColumnIterator<'frame, 'metadata> as std::iter::Iterator>::Item>"))
        self.assertTrue(row["errors"]["item"])
        self.assertIn("DeserializationError", row["errors"]["result_type"])


if __name__ == "__main__":
    unittest.main()
