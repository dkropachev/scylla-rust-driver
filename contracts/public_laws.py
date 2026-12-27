"""Observable obligations for the concrete API. See PUBLIC_API.md for interpretation.

Each selector denotes a family parameterized by its receiver, argument types
and method. The indexer instantiates it for each actual rustc definition,
including trait declarations and implementations. Unknown methods are gaps.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Law:
    result: str
    writes: str = ""
    requires: str = ""
    failure: str = ""


LAWS = {}


def bind(owners, methods, *args, **kwargs):
    law = Law(*args, **kwargs)
    for owner in owners.split():
        for method in methods.split():
            key = (owner, method)
            if key in LAWS:
                raise ValueError(f"overlapping API laws: {key}")
            LAWS[key] = law


# Public request boundaries. A server error is distinct from a locally
# rejected call. Return from an iterator constructor need not end fetching.
REQUEST = "admission attempts wire observers metadata rng"
CACHE = " cache"
QUERY = "Use the text for query, the prepared ID for execute and prebound bytes for execute_bound. Preserve value order and effective options."
FAILURE = "Report admission or input failure before dispatch, otherwise preserve the selected failing stage and its cause. An exhausted attempt budget preserves the last failure. The outer duration and the inner runner timeout each apply until their own scope ends. A lost response leaves the server effect unknown."

IGNORED = (" If the selected retry policy returns IgnoreWriteError, return a synthesized Void result "
           "with that attempt's coordinator, no tracing ID, no warnings and no continuation. "
           "This success does not establish that the server applied the write.")
SET_KEYSPACE = (" On a SET_KEYSPACE response, record the returned name before validation and "
                "propagate the switch case-sensitively. The local change survives switch failure or cancellation.")

for owner in ("Session", "CachingSession"):
    effects = REQUEST
    prepare = ""
    if owner == "CachingSession":
        effects += CACHE
        prepare = " Resolve exact text in the active keyspace generation, preparing on miss. Cache insertions or eviction may outlive this call."
    bind(owner, "query_unpaged execute_unpaged execute_bound_unpaged",
         QUERY + prepare + " On a completed response return one unpaged QueryResult with the winning response metadata. Reject unexpected continuation." + IGNORED + SET_KEYSPACE,
         effects + " keyspace", failure=FAILURE)
    bind(owner, "query_single_page execute_single_page execute_bound_single_page",
         QUERY + prepare + " Start or resume exactly at the supplied state. Return the page and the peer's continuation or Finished." + IGNORED + SET_KEYSPACE,
         effects + " keyspace", "A resumed state belongs to the same statement and values.", FAILURE)
    bind(owner, "query_iter execute_iter execute_bound_iter",
         QUERY + prepare + " Fetch the first page on the caller task. Only if it has a continuation, spawn a page-fetch worker "
         "and transfer its abort handle to the returned pager. Deliver the chain in order. Subsequent page errors belong to the stream."
         " IgnoreWriteError on the first page yields an empty pager with the coordinator and no trace ID. "
         "On a later page it stops fetching. Only the first page can switch keyspace and then yields an empty pager." + SET_KEYSPACE,
         effects + " pager workers wake keyspace", failure=FAILURE)
    bind(owner, "batch",
         "Pair each statement with its own row, preserving index, batch kind and options." + prepare +
         " Return the batch result, including any conditional rows. Reject more than 65535 statements." + IGNORED + SET_KEYSPACE,
         effects + " keyspace", failure=FAILURE)
    bind(owner, "prepare_batch",
         "Return the batch with text statements prepared in their original positions, retaining existing prepared entries and batch settings." + prepare,
         effects, failure="Report a failed preparation or elapsed outer duration. Successful prior preparations can remain installed.")

bind("Session GenericSessionBuilder", "connect build",
     "Establish a session with the selected settings, contact points, initial metadata and pools. After validating configuration, sample a v4 session UUID. Apply configured connection deadlines and any initial keyspace before returning. Empty seeds yield EmptyKnownNodesList.",
     "dns connections workers metadata observers wire callbacks authentication keyspace timer rng wake", "Run on a Tokio runtime.",
     "Report configuration, resolution, initial cluster or requested keyspace failure. Stop partially started workers.")
bind("Session", "prepare",
     "Return statement ID and parameter and result metadata for this text and keyspace. Require agreeing successful IDs, marker layouts and partition key positions.",
     REQUEST, failure="Reject shutdown, unavailable pool, no successful preparation, elapsed outer duration or mismatched IDs or bind layouts.")
bind("Session", "use_keyspace",
     "After admission record the requested name, then validate and select the identifier under the case flag. Return unit after the accepted USE.",
     REQUEST + " keyspace", failure="Closed admission preserves the stored name. Reject invalid identifiers locally after storing the new name. A failed switch or elapsed outer duration can leave a mix of connection keyspaces.")
bind("Session", "refresh_metadata",
     "Request an explicit metadata refresh and await its outcome. Successful publication replaces a coherent snapshot.",
     REQUEST + " workers", failure="Report shutdown, transport or metadata failure. Retained snapshots remain valid.")
bind("Session", "check_schema_agreement",
     "Return Some(common version) for agreeing observed participants or None on disagreement.", REQUEST)
bind("Session", "await_schema_agreement",
     "Repeat the agreement check until a common version is observed or the configured wait fails.", REQUEST + " timer")
bind("Session", "get_tracing_info",
     "Read the session and event records for the supplied tracing ID using the tracing retry budget. Report exhausted empty results." + SET_KEYSPACE, REQUEST + " timer keyspace")
bind("Session", "shutdown",
     "Close admission on first poll. Wait for in-flight work, stop tracked session workers and close pools before returning unit. Repeated close remains safe.",
     "admission workers connections")
bind("Session", "shutdown_forced",
     "Close admission and stop tracked session workers and pools without waiting for all admitted operations to finish. They may observe connection failure.",
     "admission workers connections")
bind("Session", "shutdown_timeout",
     "Return true on graceful completion. On timer expiry force shutdown and return false after teardown. Expiry does not bound return time.",
     "admission workers connections timer")
bind("Session", "is_shutdown", "True exactly when admission is closed, even if work is still draining.")
bind("Session", "get_keyspace", "Return the last locally stored keyspace name even if invalid or the switch failed. Return None before any store.")
bind("Session", "get_cluster_state", "Return a shared snapshot unaffected by later snapshot replacement.")
bind("Session", "get_metrics", "Return a handle to this session's live counters.")
bind("Session", "session_id", "Return the same UUID throughout this session's lifetime.")
bind("Session", "get_default_execution_profile_handle", "Borrow the session's default profile indirection, preserving shared remaps.")
bind("CachingSession", "add_prepared_statement", "Look up the exact text in the session keyspace generation. Configure a hit with this query’s options and page size. Concurrent misses may prepare independently. Serialize publication, removing one victim only if full and inserting a new key.", REQUEST + " cache")
bind("CachingSession", "from with_hasher", "Wrap the selected session with a fresh bounded prepared cache using the selected key hasher.", requires="Positive capacity.")
bind("CachingSession", "get_session get_max_capacity", "Return the wrapped session or configured cache capacity respectively.")
bind("CachingSessionBuilder", "build", "Wrap the supplied session using the accumulated cache settings.", requires="Positive capacity.")

# Settings and builders. Methods named for an option replace only that
# option and its mutually exclusive alternatives. Contact points append.
bind("SessionConfig GenericSessionBuilder", "add_known_node add_known_nodes add_known_node_addr add_known_nodes_addr known_node known_nodes known_node_addr known_nodes_addr",
     "Append supplied host names or socket addresses in input order. Defer hostname resolution to connection.", "settings")
bind("GenericSessionBuilder", """
    address_translator authenticator_provider auto_await_schema_agreement cluster_metadata_refresh_interval
    compression connection_timeout custom_identity default_execution_profile_handle disallow_shard_aware_port
    driver_config_reporting fetch_full_schema_metadata fetch_schema_metadata host_filter hostname_resolution_timeout
    keepalive_interval keepalive_timeout keyspaces_to_fetch local_ip_address metadata_request_clientside_timeout
    metadata_request_serverside_timeout periodic_metadata_fetch_mode pool_size prefer_datacenter
    prefer_datacenter_and_rack prefer_no_datacenter refresh_metadata_on_auto_schema_agreement
    schema_agreement_interval schema_agreement_timeout shard_aware_local_port_range tcp_keepalive_interval
    tcp_linger tcp_nodelay tcp_recv_buffer_size tcp_reuse_address tcp_send_buffer_size tcp_zero_linger
    timestamp_generator tls_context tracing_info_fetch_attempts tracing_info_fetch_consistency
    tracing_info_fetch_interval use_keyspace user write_coalescing write_coalescing_delay
    """, "Return the builder with the named option applied. Location choices replace one another. user installs plaintext authentication. Defer network activity to build.", "settings")
bind("DefaultPolicyBuilder", "enable_shuffling_replicas inherit_location_preference latency_awareness permit_dc_failover prefer_datacenter prefer_datacenter_and_rack prefer_no_datacenter token_aware",
     "Return the builder with the indicated routing option. A location choice supersedes the previous preference.", "settings")
bind("LatencyAwarenessBuilder", "exclusion_threshold minimum_measurements retry_period scale update_rate",
     "Set the indicated exclusion, sampling or time parameter for latency tracking and retain the others.", "settings")
bind("CachingSessionBuilder", "max_capacity", "Set the prepared cache capacity in entries.", "settings", "Capacity must be positive. Zero panics.")
bind("CachingSessionBuilder", "hasher use_cached_result_metadata",
     "Return the cache builder with the selected hasher, capacity or metadata reuse flag.", "settings")
bind("ExecutionProfileBuilder", "consistency load_balancing_policy request_timeout retry_policy serial_consistency speculative_execution_policy",
     "Replace the profile default for the named execution option. Retain explicit disabling via None.", "settings")
bind("ExecutionProfileBuilder", "build", "Materialize an immutable profile with supplied overrides and defaults for unset options.")
bind("DefaultPolicyBuilder", "build", "Build a routing policy with the selected locality and replica order. A fixed shuffle can sample its seed here. Enabling latency awareness starts a periodic updater owned by the policy.", "workers timer rng")
bind("DefaultPolicy ExecutionProfile", "builder", "Return the corresponding builder with default settings.")
bind("ExecutionProfile ExecutionProfileHandle", "to_builder pointee_to_builder",
     "Seed an independent builder from the current profile snapshot.")
bind("ExecutionProfile", "into_handle into_handle_with_label",
     "Create an indirection initially pointing to this profile, with the supplied label if present.")
bind("ExecutionProfileHandle", "map_to_another_profile", "Atomically replace the profile for all clones. Existing snapshots keep their old values.", "profile")
bind("ExecutionProfileHandle", "to_profile", "Load a coherent snapshot of the currently mapped profile.")
bind("SessionConfig SelfIdentity ExecutionProfileBuilder DefaultPolicyBuilder LatencyAwarenessBuilder",
     "new", "Start with the type's default settings and no supplied endpoints or user overrides.")
bind("GenericSessionBuilder", "execution_limits",
     "Replace all three session ceilings. Each None disables that ceiling. Preserve all other settings.", "settings")
bind("GenericSessionBuilder", "new", "Start with default settings and no endpoints. Client routing mode retains the supplied client routes configuration.")
bind("CachingSessionBuilder", "new new_shared", "Start a cache builder owning or sharing the supplied session according to its type.")
bind("SelfIdentity", "set_application_name set_application_version set_client_id set_custom_driver_name set_custom_driver_version with_application_name with_application_version with_client_id with_custom_driver_name with_custom_driver_version",
     "Replace the named identity field. The with variant returns the updated identity.", "settings")
bind("Statement", "new", "Own the supplied CQL text unchanged with default options and default page size.")
bind("Batch", "new new_with_statements", "Set the given batch mode. Start empty or retain the supplied statement sequence in order.")
bind("Batch", "append_statement", "Add exactly one converted statement at the end.", "statements")
STATEMENTS = "Batch Statement PreparedStatement BoundStatement"
bind(STATEMENTS, "set_consistency set_execution_profile_handle set_history_listener set_is_idempotent set_load_balancing_policy set_request_timeout set_retry_policy set_serial_consistency set_timestamp set_tracing set_use_cached_result_metadata",
     "Set the named override on this statement. Explicit serial None suppresses the profile setting. No execution occurs.", "settings")
bind(STATEMENTS, "set_page_size with_page_size",
     "Use the supplied row count as page size. Return the modified statement for with_page_size.",
     "settings", "Positive signed page size. Nonpositive sizes panic.")
bind(STATEMENTS, "unset_consistency unset_serial_consistency remove_history_listener",
     "Remove just this override or listener. Unset consistency again permits profile fallback.", "settings")
bind(STATEMENTS + " SelfIdentity ExecutionProfile",
     """get_application_name get_application_version get_client_id get_custom_driver_name get_custom_driver_version
     get_consistency get_execution_profile_handle get_is_idempotent get_load_balancing_policy get_page_size
     get_request_timeout get_retry_policy get_serial_consistency get_speculative_execution_policy get_timestamp
     get_tracing get_type get_use_cached_result_metadata""",
     "Read the named setting without mutation. Statement getters observe local settings, flattening optional serial consistency. Profile getters expose resolved defaults.")
bind("PreparedStatement", """get_current_result_set_col_specs get_id get_keyspace_name get_partitioner_name
     get_prepare_tracing_ids get_result_set_col_specs get_statement get_table_name get_table_spec get_variable_col_specs
     get_variable_pk_indexes is_confirmed_lwt is_token_aware""",
     "Project the indicated field or predicate of this preparation. Current column specs guard a live snapshot. Preserve marker and partition-key index order.")
bind("ColumnSpecsGuard", "get", "Borrow the column specifications pinned by the guard.")
bind("PreparedStatement", "bind", "Serialize markers against the prepared parameter types and capture the prepared statement and encoded row together.", "callbacks")
bind("BoundStatement", "prepared", "Borrow the preparation captured when binding this row.")
bind("PreparedStatement", "compute_partition_key",
     "Gather bound values by marker index, then emit present values in partition-key sequence order. "
     "A single value is unframed. Each composite value has a big-endian u16 length and zero terminator.", "callbacks")
bind("PreparedStatement BoundStatement ClusterState", "calculate_token compute_token",
     "Hash the encoded partition key with the selected partitioner. Preserve absent routing information where the type permits None.", "callbacks")

# Results and streams
bind("QueryPager TypedRowStream", "column_specs request_coordinators tracing_ids",
     "Expose current column metadata, or the requested coordinator or tracing sequence for pages observed so far, in page order.")
bind("QueryPager", "type_check", "Check the requested row type against the current page only.", "callbacks")
bind("QueryPager", "rows_stream", "Transfer the pager into a typed stream after checking row compatibility. Transfer the page receiver and any worker handle with it.", "pager workers callbacks")
bind("Stream", "poll_next",
     "Yield Pending with a wake path, the next row or page/decoding error, or None on exhaustion. Empty intermediate pages do not end a live chain.",
     "pager workers wake callbacks", "Poll a live pinned stream with a valid task context.")
bind("PagingState", "start", "Represent the first page by absence of a token.")
bind("PagingState PagingStateResponse", "new_from_raw_bytes", "Retain the supplied opaque bytes, including an empty token.")
bind("PagingState", "as_bytes_slice", "Return the current raw token, absent for start.")
bind("PagingStateResponse", "finished into_paging_control_flow",
     "Finished corresponds to Break. Otherwise Continue carries precisely the next token.")
bind("Coordinator", "connection_address node shard", "Return the requested coordinate of the attempt that produced the result.")
bind("QueryResult QueryRowsResult", "request_coordinator tracing_id warnings",
     "Read the coordinator, optional trace ID or warnings in response order without consuming row bytes.")
bind("QueryResult", "is_rows result_not_rows",
     "is_rows holds exactly for a rows body. result_not_rows succeeds exactly for its complement.")
bind("QueryResult", "into_rows_result",
     "Keep the coordinator, warnings and trace when decoding rows metadata. Reject non-row results or malformed metadata.")
bind("QueryRowsResult", "column_specs rows_bytes_size rows_num",
     "Project metadata, encoded row payload size or declared row count, without consuming any rows.")
bind("QueryRowsResult", "rows", "Type-check once and return an iterator from the first row. Later row failures remain item errors.", "callbacks")
bind("QueryRowsResult", "first_row maybe_first_row",
     "Decode only the first row. Empty yields RowsEmpty or None respectively. Propagate type or decoding failure.", "callbacks")
bind("QueryRowsResult", "single_row", "Require exactly one declared row and decode it, preserving count, type or decoding failure.", "callbacks")
bind("ColumnSpecs", "new as_slice iter len", "Preserve the ordered specification slice, with length equal to its column count.")
bind("ColumnSpecs", "get_by_index get_by_name", "Return the zero-based entry or first name match with index. Missing entries yield None.")

# Routing, discovery, callbacks and telemetry
bind("ClusterState", "cluster_name get_keyspace get_node_by_host_id get_nodes_info keyspaces_iter replica_locator",
     "Read only this topology snapshot. Key and host lookups use exact identities. Include zero-token nodes in the node collection.")
bind("ClusterState", "get_endpoints",
     "Serialize the partition key against this table, compute its token and perform try_get_token_endpoints. Propagate encoding and lookup failures.", "callbacks")
bind("ClusterState", "get_token_endpoints try_get_token_endpoints",
     "Enumerate replicas with their shards under this keyspace strategy and any tablet overrides. A missing keyspace returns an empty list for get_token_endpoints and UnknownTable for try_get_token_endpoints.")
bind("ReplicaLocator", "replicas_for_token",
     "Compute node/shard placement for this key or token, table and replication strategy under this snapshot, honoring tablet information where available.")
bind("ReplicaLocator", "datacenter_names ring unique_nodes_in_datacenter_ring unique_nodes_in_global_ring",
     "Project the requested ring or datacenters. A unique-node traversal emits each included node once.")
bind("ReplicaSet", "choose_filtered", "Choose an eligible replica satisfying the predicate, or None when none match.", "rng callbacks")
bind("ReplicaSet", "into_replicas_ordered", "Consume this replica view and enumerate its members in placement order.")
bind("TokenRing ReplicaSet", "is_empty len", "Return cardinality or the predicate that it is zero.")
bind("TokenRing", "iter", "Enumerate ring entries in ascending token order.")
bind("TokenRing", "ring_range ring_range_full get_elem_for_token",
     "Start at the first equal token or the next greater one, wrapping at end. Traverse once with or without tokens, or return just the first member if any.")
bind("Token", "new", "Normalize i64::MIN to i64::MAX. Preserve every other signed token.")
bind("Token", "value", "Project the stored signed token, including the short CDC sentinel.")
bind("Partitioner", "build_hasher", "Initialize the chosen partitioner's empty byte stream.")
bind("Partitioner", "hash_one", "Return the token from one write followed by finish with this partitioner.")
bind("PartitionerHasher", "write", "Append the entire byte chunk to the logical partition key.", "hasher")
bind("PartitionerHasher", "finish", "Hash the concatenated bytes in write order using the selected partitioner, independent of chunk boundaries.")
bind("ShardAwarePortRange", "new", "Return the requested inclusive interval exactly when 1024 <= start <= end, otherwise InvalidShardAwarePortRange.")
bind("Sharder", "new", "Keep the positive shard count and number of ignored high bits.")
bind("Sharder", "shard_of", "Bias the signed token by 2^63, shift left by msb_ignore modulo 2^64, multiply by the shard count and take the upper 64 bits.", requires="msb_ignore < 64.")
bind("Sharder", "shard_of_source_port", "Return source_port modulo the positive shard count.")
bind("Sharder", "draw_source_port_for_shard iter_source_ports_for_shard",
     "Select one eligible port or rotate through all eligible ports once. Eligible ports lie in [49152,65535] with the supplied shard remainder.",
     "rng", "Shard below shard count. A single draw needs a nonempty eligible set.")
bind("Node", "is_connected is_enabled is_scylladb sharder",
     "Inspect this node's current pool availability, filter eligibility, Scylla identification or sharding information as selected.")
bind("UntranslatedPeer NodeAddr HostEventContext NodeLocationPreference", "addr datacenter host_id ip port rack untranslated_address",
     "Project the selected address or location field of this specific peer, preserving absence.")
bind("ClientRoutesConfig", "new", "Retain the supplied routes. Reject an empty connection ID collection.")
bind("ClientRoutesProxy", "new_with_connection_id with_overridden_hostname", "Associate the proxy with its connection ID or replace the hostname while preserving the ID.")
bind("AddressTranslator", "translate_address", "Return the mapping for this untranslated peer or an explicit translation error.", "callbacks")
bind("AllowListHostFilter", "new", "Resolve every supplied address and retain the union of successful results. Propagate resolution failure.", "dns")
bind("DcHostFilter", "new", "Select the supplied datacenter for exact matching.")
bind("HostFilter", "accept",
     "AcceptAll admits every peer. Dc requires equal present datacenter. AllowList checks translatable addresses and accepts untranslatable peers. Extensions apply their declared predicate.", "callbacks")
bind("HostFilter LoadBalancingPolicy RetryPolicy SpeculativeExecutionPolicy", "as_any",
     "Return None or a type-erased reference to this very instance.")
bind("RetryPolicy SpeculativeExecutionPolicy LoadBalancingPolicy", "reported_name name",
     "Expose the policy's diagnostic name, preserving absence for unreported policies.")
bind("HostListener", "on_event", "Deliver the indicated host transition and its context to the listener.", "callbacks")
bind("RoutingInfo", "should_route_as_lwt", "True for confirmed LWT or Serial or LocalSerial consistency. False otherwise.")
bind("Plan", "new", "Start an unconsumed plan for the selected policy, routing input and cluster snapshot.")
bind("SingleTargetLoadBalancingPolicy", "new", "Restrict routing to the supplied target.")
bind("LoadBalancingPolicy", "pick fallback",
     "Select an eligible initial target or request fallback. The fallback iterator respects policy filters, locality, replica ordering and any explicit failover setting.",
     "callbacks rng policy")
bind("AttemptTarget", "coordinator",
     "For a node attempt identify its node, shard and connection address. Single-connection attempts use unit.")
bind("NodeAttemptTarget", "get_connection",
     "Select an available pooled connection for the requested shard or report the pool error. Selection can draw a random candidate.", "connections rng")
bind("SingleConnectionTarget", "get_connection", "Return a shared handle to the specified connection.", "connections")
bind("LoadBalancingPolicy AttemptTarget", "on_request_failure on_request_success on_attempt_failure on_attempt_success",
     "Notify the selected policy about this outcome and latency. Update only policy observations.", "callbacks policy clock")
bind("FetchOnCandidate", "fetch", "Fetch metadata using the candidate control connection, preserving fetch failure. A multi-page fetch can start a tracked page worker.", "connections wire metadata workers rng timer wake callbacks")
bind("DefaultRetryPolicy DefaultRetrySession DowngradingConsistencyRetryPolicy DowngradingConsistencyRetrySession FallthroughRetryPolicy",
     "new", "Create the named policy or its fresh session with no retry allowance spent.")
bind("RetryPolicy", "new_session", "Return a distinct per-request retry state for this policy with every allowance initially available.", "callbacks")
bind("RetrySession", "reset", "Restore all used retry allowances to the initial state.", "policy")
bind("RetrySession", "decide_should_retry",
     "Select stop, retry same, retry next or ignore according to the supplied failure, consistency, idempotence and remaining allowances. Fallthrough always stops. Only a policy explicitly permitting a downgrade or ignored write may select it.",
     "policy callbacks")
bind("SpeculativeExecutionPolicy", "max_retry_count retry_interval",
     "Return the extra-attempt budget or launch delay under this policy's configuration and metrics.", "callbacks")
bind("SimpleTimestampGenerator MonotonicTimestampGenerator", "new", "Start the selected timestamp generator with no prior issued timestamp.")
bind("MonotonicTimestampGenerator", "with_warning_times without_warnings",
     "Set the drift warning schedule or suppress those warnings without changing the generation rule.", "settings")
bind("TimestampGenerator", "next_timestamp",
     "Report wall-clock microseconds for Simple. Monotonic must linearize strictly increasing results even on clock regression.", "clock policy observers", "Timestamps, including any successor, fit i64.")
bind("HistoryCollector", "new", "Start an empty ordered event log.")
bind("HistoryCollector", "clone_collected clone_structured_history", "Snapshot recorded events without consuming them, grouping by request and attempt for structured history.")
bind("HistoryCollector", "take_collected take_structured_history", "Return and drain the recorded prefix once, grouping by request and attempt for structured history.", "observers")
bind("HistoryListener", "log_attempt_error log_attempt_start log_attempt_success log_new_speculative_fiber log_request_error log_request_start log_request_success",
     "Record this event against its parent IDs. Starts supply correlation IDs used by later success or error events.", "callbacks observers clock")
bind("TracingInfo", "nodes", "Enumerate node addresses represented by the trace events.")
bind("Metrics", """
     get_connection_timeouts get_errors_automatically_paged_num get_errors_iter_num get_errors_manually_paged_num
     get_errors_num get_errors_unpaged_num get_fifteen_minute_rate get_five_minute_rate get_latency_avg_ms
     get_latency_percentile_ms get_mean_rate get_one_minute_rate get_queries_iter_num get_queries_num
     get_request_timeouts get_requests_automatically_paged_num get_requests_manually_paged_num get_requests_unpaged_num
     get_retries_num get_snapshot get_total_connections""",
     "Observe the selected counter, time window, snapshot or latency statistic in the named units. Do not reset accumulated values. Multiple reads need not be atomic together.")
bind("PlainTextAuthenticator", "new", "Retain the supplied username and password for authentication only.")
bind("AuthenticatorProvider", "start_authentication_session", "Select an authentication exchange for the server authenticator name. Return its initial token and continuation or reject.", "callbacks authentication")
bind("AuthenticatorSession", "evaluate_challenge success", "Advance this exchange using the supplied challenge or success token. Emit the next response if required or report authentication failure.", "callbacks authentication")
bind("OpenSsl010Config", "new from_dangerous_builder", "Retain the selected TLS configuration. The supplied builder remains responsible for its provider settings.", "authentication")
bind("OpenSsl010Config", "set_use_tls_tickets", "Change the ticket reuse preference for subsequent connections.", "settings")
bind("OpenSsl010Config", "use_tls_tickets", "Read the configured ticket reuse preference.")

# Codecs. "Cell" denotes the CQL value, including its length where required.
bind("types", "read_byte read_short read_int read_long read_int_length read_short_length read_uuid read_consistency read_inet",
     "Consume one network-order field of the indicated width. Check length conversion, consistency tag and address family before accepting them.", "cursor")
bind("types", "read_bytes read_short_bytes read_string read_long_string read_bytes_map read_string_list read_string_map read_string_multimap",
     "Read the CQL count or length, then exactly its payload or entries, validating UTF-8 for strings. Leave trailing fields untouched on success.", "cursor")
bind("types", "read_bytes_opt",
     "Consume a signed 32-bit length. Any negative length yields None, otherwise return exactly that many bytes.", "cursor")
bind("types", "read_value",
     "Consume the signed 32-bit length. -1 is Null, -2 is Unset, smaller values are invalid. Return the exact declared payload for nonnegative lengths.", "cursor")
bind("types", """
     write_bytes write_bytes_map write_bytes_opt write_consistency write_inet write_int write_long write_long_string
     write_serial_consistency write_short write_short_bytes write_string write_string_list write_string_map
     write_string_multimap write_uuid""",
     "Append one CQL field in network order. Use u16 counts for collections, short bytes and strings, i32 lengths for bytes and long strings, -1 for absent bytes. Preserve list order and all map associations.",
     "buffer", "Destination has room. Counts must fit their field for infallible writes.",
     "Checked length overflow rejects the field. A written prefix can remain.")
bind("frame", "compress_append", "Append the payload compressed with the negotiated algorithm and its protocol length convention. Reject input or encoded output above 256 MiB.", "buffer")
bind("frame", "decompress", "Recover exactly the advertised output for the selected codec, at most 256 MiB, or report an error without returning a partial success.")
bind("frame", "parse_response_body_extensions",
     "Process negotiated compression, tracing ID, warnings and custom payload according to flags. Return the remaining response body.")
bind("frame", "read_response_frame",
     "Consume one complete server frame. Validate direction, version, opcode and the 256 MiB limit. Return parameters, opcode and exactly the declared body with its stream ID. Discard the connection on error.", "transport")
bind("SerializedRequest", "make", "Construct one request frame for this opcode, tracing flag and selected compression. Length describes the encoded body. Enforce a 256 MiB wire body limit and a separate local 256 MiB plain body limit, including when compression would fit.", "callbacks")
bind("SerializedRequest", "get_data", "Borrow the entire encoded request unchanged.")
bind("SerializedRequest", "set_stream", "Replace only bytes 2 and 3 with the supplied big-endian stream ID.", "buffer")
bind("SerializableRequest QueryParameters SchemaChangeEvent test_utils", "serialize to_bytes",
     "Encode the selected request, parameter block, event or test metadata in CQL field order. Presence bits match the optional fields. to_bytes owns the result.", "buffer callbacks")
bind("SerializableRequest", "serialized_size_hint", "Provide a valid lower bound and an optional valid upper bound. Only the lower bound governs initial reservation and early size rejection.")
bind("BatchRoutingHint", "with_routing_statement without_routing_statement",
     "Set or omit the designated statement index and retain the supplied tablet version information.")
bind("BatchRoutingHint", "get_routing_statement_index get_tablet_version_block", "Project the requested routing hint component, preserving absence.")
bind("Request", "get_consistency get_serial_consistency", "Read the request's encoded regular or serial consistency if present.")
bind("""DeserializableRequest Request QueryParameters Response Result Authenticate AuthChallenge AuthSuccess Error
     Supported SchemaChangeEvent StatusChangeEvent TopologyChangeEvent ClientRoutesChangeEvent Event""", "deserialize",
     "Parse the encoded fields for this message kind in protocol order. Dispatch by opcode or nested discriminant, retain metadata and reject unsupported tags or truncated fields.",
     "cursor", failure="Reject at the first failed field with the corresponding parse error. Already consumed prefixes may remain consumed.")
bind("Response NonErrorResponse CqlResponseParseError", "to_response_kind", "Return the discriminant of the corresponding response kind.")
bind("Response", "into_non_error_response", "Return the same non-error variant and payload, or the peer's error with its reason.")
bind("ProtocolFeatures", "parse_from_supported", "Derive negotiated capabilities and metadata masks solely from advertised options.")
bind("ProtocolFeatures", "add_startup_options", "Insert startup entries for negotiated extensions into the supplied options.", "settings")
bind("ProtocolFeatures", "prepared_flags_contain_lwt_mark", "Check the negotiated LWT mask against the prepared metadata flags.")
bind("Compression WriteType", "as_str", "Return the protocol spelling of this variant.")
bind("DbError", "code", "Return the CQL error number for this variant, preserving an unknown numeric code.")
bind("DbError", "can_speculative_retry", "True exactly for Unavailable, Overloaded, IsBootstrapping, ReadTimeout, WriteTimeout, ReadFailure, WriteFailure, Unprepared, ServerError and RateLimitReached.")
bind("Consistency", "is_serial", "True exactly for Serial and LocalSerial.")
bind("RawValue", "as_value", "Return the borrowed payload for Value and None for Null and Unset.")
bind("RowSerializationContext", "columns empty from_prepared from_specs",
     "Observe or establish the ordered marker specifications from the indicated source, with zero entries for empty.")
bind("SerializeValue", "serialize", "Write exactly one cell compatible with the requested type. Keep null, unset and empty distinct and return a completion witness only on success.",
     "buffer callbacks", failure="Report type mismatch, nested serialization failure or size overflow. Discard an unfinished cell.")
bind("SerializeRow ByName InOrder SerializeRowInOrder", "serialize serialize_in_order",
     "Encode one cell per requested marker in metadata order. Match by name or position as selected, preserving duplicate marker occurrences.",
     "buffer callbacks", failure="Reject missing, excess or incompatible fields. A written prefix may remain.")
bind("SerializeRow SerializedValues", "is_empty", "True exactly when this row supplies no values.")
bind("SerializeRowByName", "partial", "Start named field matching with no field marked used.")
bind("PartialSerializeRowByName", "serialize_field", "Match the requested column by name, record its use and serialize its cell.", "cursor buffer callbacks")
bind("PartialSerializeRowByName", "check_missing", "Check that all required fields participated in the named mapping.")
bind("NextColumnSerializer row", "serialize serialize_column finish",
     "Match each requested field to the next compatible column. Serialize a cell on a match. On finish check for missing or extra columns.", "cursor buffer callbacks")
bind("BatchValues RawBatchValues", "batch_values_iter", "Return a fresh cursor over the supplied rows in batch order.")
bind("BatchValuesFromIterator RawBatchValuesAdapter", "new", "Wrap the supplied value source without reordering its rows.")
bind("BatchValuesIterator RawBatchValuesIterator", "count", "Consume the remaining sequence and return its row count.", "cursor callbacks", "Finite input.")
bind("BatchValuesIterator RawBatchValuesIterator", "is_empty_next skip_next",
     "Consume one row, returning its emptiness or unit respectively. Return None on exhaustion.", "cursor callbacks")
bind("BatchValuesIterator RawBatchValuesIterator", "serialize_next",
     "Consume and encode one row or return its serialization error. Return None only on exhaustion.", "cursor callbacks buffer")
bind("SerializedValues", "new", "Start with no elements and zero payload bytes.")
bind("SerializedValues", "from_closure from_serializable", "Capture exactly the serialized cells and count from the supplied callback. Reject count overflow.", "callbacks")
bind("SerializedValues", "new_from_frame", "Consume a u16 count and exactly that many length-prefixed cells. Retain cell bytes without the count.", "cursor")
bind("SerializedValues", "add_value", "Append one encoded cell and increment count by one.", "buffer callbacks",
     failure="Reject a 65536th value or failed serialization, restoring both count and payload length.")
bind("SerializedValues", "write_to_request", "Append the u16 count followed by the unchanged encoded cells.", "buffer", "Output has room.")
bind("SerializedValues", "element_count buffer_size iter", "Expose cell count, encoded payload length or a cursor over all cells in insertion order.")
bind("RowWriter CellWriter", "new new_without_size", "Borrow the output at its current end. Start a zero-count row or one cell with the selected length mode.")
bind("RowWriter", "value_count", "Return the number of cell writers issued including cells appended from another row.")
bind("RowWriter", "append_serialize_row make_cell_writer", "Append the row and its count or increment count by one and return the next cell writer.", "buffer")
bind("CellWriter", "set_null set_unset", "Consume this writer by appending the signed big-endian i32 -1 for null or -2 for unset.", "buffer")
bind("CellWriter", "set_value", "Reject lengths above i32::MAX. Write the selected prefix followed by exactly the supplied bytes.", "buffer")
bind("CellWriter", "into_value_builder", "Start a single incremental value, reserving space for its length where required.", "buffer")
bind("CellValueBuilder", "make_sub_writer make_sub_writer_with_vint_size make_sub_writer_without_size",
     "Lend the next cell writer with i32, unsigned vint or omitted length respectively.")
bind("CellValueBuilder", "append_bytes", "Append bytes in order to the current value.", "buffer")
bind("CellValueBuilder", "finish", "Finalize the selected size prefix for the accumulated payload, rejecting overflow before returning a completion witness.", "buffer")
bind("DeserializeValue DeserializeRow ColumnIterator frame_slice", "type_check",
     "Accept a compatible source type or ordered set of columns for the target Rust type and mapping attributes. A raw FrameSlice accepts any type.", "callbacks")
bind("DeserializeValue DeserializeRow frame_slice value", "deserialize deser_cql_value",
     "Decode exactly the represented cell or row under its metadata. Preserve nullability, field order and frame lifetimes. Lazy containers can defer element errors.",
     "cursor callbacks", "For typed decoding, type_check succeeded on these same specifications.",
     "Reject malformed values or incompatible nulls and propagate nested errors with field context.")
bind("FrameSlice", "new new_empty new_borrowed", "Start over all supplied bytes or the empty slice. Borrowed slices use an empty original frame.")
bind("FrameSlice", "as_original_frame_bytes as_slice as_slice_mut is_empty to_bytes",
     "Expose the original frame, remaining slice, mutable cursor or its emptiness as requested. to_bytes owns exactly the remaining content, copying when necessary.")
bind("FrameSlice", "read_exact_bytes read_n_bytes read_cql_bytes",
     "Consume exactly the requested length or one signed-length CQL byte field. A negative CQL length yields None. read_n_bytes yields None on empty input.",
     "cursor", failure="Reject insufficient input without advancing.")
bind("FrameSlice", "split_at chunks_exact", "Split at mid preserving both parts or enumerate complete fixed-width chunks without the tail.", requires="mid <= remaining length and chunk size > 0 where applicable.")
bind("RawRowIterator RawRowLendingIterator TypedRowIterator ColumnIterator", "new",
     "Start before the first declared row or column with the supplied bytes and metadata. Check target compatibility when constructing a typed iterator.", "callbacks")
bind("RawRowIterator RawRowLendingIterator TypedRowIterator ColumnIterator UdtIterator",
     "metadata rows_remaining specs columns_remaining fields", "Expose the bound metadata or number of items remaining at this cursor.")
bind("VectorIterator", "into_vec", "Decode all remaining elements in order, returning the first element error.", "cursor callbacks")
bind("DeserializedMetadataAndRawRows", "metadata metadata_and_rows_bytes_size raw_rows rows_bytes_size rows_count rows_iter mock_empty",
     "Preserve the metadata and raw row suffix. Expose their requested lengths, declared row count or fresh cursor. The empty fixture has zero rows.")
bind("ColumnSpec TableSpec ResultMetadata", "borrowed owned into_owned to_owned",
     "Keep table identities, column names, types, ordering and metadata ID unchanged while selecting borrowed or independent storage.")
bind("ColumnSpec TableSpec ResultMetadata", "name table_spec typ ks_name table_name col_count col_specs id",
     "Read the named component of this specification or metadata, preserving column order and optional IDs.")
bind("ColumnType NativeType", "type_size_for_vector", "Return 1 for Boolean, 4 for Float or Int, 8 for BigInt, Timestamp or Double and 16 for UUID or Timeuuid. Multiply a known inner width by vector dimension recursively. Otherwise None.")
bind("ColumnType", "supports_special_empty_value", "Return false for Counter, Duration, collections and user-defined types, true for all others.")
bind("ParserState", "new", "Start parsing at the beginning of the supplied text.")
bind("ParserState", "accept take_while skip_white parse_while parse_u16",
     "Consume only the accepted literal, maximal predicate or whitespace prefix, or a fitting decimal u16 respectively. Return the residual suffix.", "cursor callbacks")
bind("ParserState ParseError", "calculate_position get_remaining is_at_eof get_cause error",
     "Use the original input and residual suffix to locate the cursor, detect exhaustion or retain the parse cause and position.")
bind("test_utils", "new_for_test", "Build test result metadata from the supplied column list.")

# Value types, generated traits and failure projections
bind("ColumnType", "into_owned", "Own all nested names and types, preserving UDT, vector, collection and tuple structure.")
bind("MaybeUnset", "from_option", "Map Some(v) to Set(v) and None to Unset, distinct from CQL null.")
bind("CqlValue", """
     as_ascii as_bigint as_blob as_boolean as_counter as_cql_date as_cql_duration as_cql_time as_cql_timestamp
     as_double as_float as_inet as_int as_list as_map as_set as_smallint as_text as_timeuuid as_tinyint as_udt
     as_uuid as_vector into_blob into_cql_decimal into_cql_varint into_pair_vec into_string into_udt_pair_vec into_vec""",
     "Return Some(payload) for the selected variant, otherwise None. into_vec accepts List, Set and Vector, into_string accepts Ascii and Text, into_pair_vec accepts Map and into_udt_pair_vec preserves UDT names. into methods consume the value.")
bind("CqlDecimal CqlDecimalBorrowed", "as_signed_be_bytes_slice_and_exponent from_signed_be_bytes_and_exponent from_signed_be_bytes_slice_and_exponent into_signed_be_bytes_and_exponent",
     "Preserve the signed big-endian unscaled bytes and decimal exponent exactly. Borrow, copy or transfer ownership as indicated by the signature.")
bind("CqlVarint CqlVarintBorrowed", "as_signed_bytes_be_slice from_signed_bytes_be from_signed_bytes_be_slice into_signed_bytes_be",
     "Preserve the two's-complement big-endian byte sequence including redundant sign extension.")
bind("CqlTimeuuid", "as_bytes as_fields as_u128 as_u64_pair from_bytes from_bytes_le from_fields from_fields_le from_slice from_slice_le from_u128 from_u128_le from_u64_pair nil",
     "Use the corresponding uuid::Uuid representation. nil is all zeros. Respect field versus integer endianness and reject slices whose length differs from 16.")
bind("CqlTimestamp", "now", "Sample system time in milliseconds relative to the Unix epoch.", "clock")
bind("CqlTimestamp", "checked_duration_since", "Return None if earlier is later, otherwise Some of the exact nonnegative millisecond difference.")
bind("Add Sub", "add sub",
     "Return the timestamp plus or minus the duration truncated to milliseconds.",
     requires="The signed millisecond result fits i64. Otherwise the operation panics.")
bind("AddAssign SubAssign", "add_assign sub_assign",
     "Add or subtract the duration truncated to milliseconds. Assignment stores exactly that result.", "receiver",
     "The signed millisecond result fits i64. Otherwise the operation panics.")
bind("CustomTranslationError ColumnSpecParseError SerializationError DeserializationError TypeCheckError TryFromPrimitiveError",
     "new", "Retain the supplied failure and any provided type, index or value information in the selected error wrapper.")
bind("BrokenConnectionError CustomTranslationError DeserializationError SerializationError TypeCheckError",
     "downcast_ref", "Return a borrow only when the underlying concrete error type matches the requested type.")
bind("DeserializationError SerializationError TypeCheckError", "try_downcast_mut",
     "Return an exclusive borrow only if the inner error has the requested type and its backing storage grants unique access.")
bind("ConnectionError", "is_address_unavailable_for_use", "Classify address binding failures eligible for another local port.")
bind("ConnectionSetupRequestError", "get_error", "Borrow the underlying setup request failure.")
bind("RequestError PartitionKeyError", "into_execution_error", "Map the failure into its public execution category, retaining the underlying cause or selected timeout.")
bind("row value", "mk_deser_err mk_ser_err mk_typck_err deser_error_replace_rust_name",
     "Wrap the supplied codec failure with its Rust type context, or replace that name while keeping the underlying failure.")
bind("Error", "source", "Borrow the underlying cause for a chained failure, otherwise None.")
bind("Clone", "clone", "Return an equivalent snapshot or shared handle according to the receiver's ownership. Retain shared storage for the lifetime of both owners.", "callbacks")
bind("Default", "default", "Use field defaults for derived records. Built-in policies and builders start with their documented default settings and fresh local state.")
bind("Debug Display", "fmt", "Render this value into the supplied formatter using its flags. Report a sink failure without rolling back a written prefix.", "formatter callbacks")
bind("Hash", "hash", "Feed the hasher an equality-consistent encoding. Equal keys must have identical hash contributions.", "hasher callbacks")
bind("PartialEq Ord PartialOrd", "eq cmp partial_cmp",
     "Compare these operands under the receiver's value relation. Equal ordering agrees with equality. None denotes incomparability. Total comparisons are transitive and reverse with operand order.", "callbacks")
bind("Eq", "assert_fields_are_eq", "Require field Eq obligations at compile time. Return unit without modifying the value.")
bind("From statement session value batch client_routes tls openssl", "from",
     "Convert to the named destination type. Preserve represented input at destination precision. Error injections retain the underlying cause or its public classification.")
bind("TryFrom TryInto fetching", "try_from try_into",
     "Convert if the input lies in the destination domain. Reject unrepresentable times, invalid discriminants or incompatible types with the associated error.")
bind("FromStr sharding", "from_str", "Parse the receiver's token, UUID or protocol spelling, rejecting malformed input.")
bind("AsRef", "as_ref", "Borrow the corresponding representation of this same value.")
bind("IntoIterator", "into_iter", "Transfer the sequence to a cursor at its first remaining element.")
bind("Iterator RawRowLendingIterator", "next nth",
     "Consume one item or skip n then consume one. Preserve source order and item errors. Return None on exhaustion.", "cursor callbacks")
bind("Iterator RawRowLendingIterator", "size_hint", "Bound the remaining count between the lower and any present upper estimate.")
bind("Extend", "extend", "Incorporate all supplied route entries in iterator order under the route key policy.", "receiver callbacks")
bind("scylla_macros", "deserialize_row_derive deserialize_value_derive serialize_row_derive serialize_value_derive",
     "Generate the requested row or value trait implementation with the declared generics, lifetimes, field renames, omissions and ordering policy. Invalid derives emit compiler diagnostics.", "compiler")
bind("_", "serialize deserialize", "Dispatch the enabled Serde derive over the declared fields and variants using the caller's serializer or deserializer. Propagate its format error.", "callbacks buffer cursor")

DROPS = {
    "client::session::Session": Law("Close admission and signal tracked session work to stop without waiting for connection closure. Pager-owned tasks retain their own abort handles.", "admission workers"),
    "client::pager::slot_channel::SlotSender": Law("Publish sender loss and wake a registered receiving task after unlocking.", "pager wake"),
    "cluster::metadata::merge_channel::Sender": Law("Publish sender loss before notifying the receiver.", "metadata wake"),
    "cluster::metadata::merge_channel::Receiver": Law("Publish receiver loss to the sender.", "metadata"),
    "network::connection::RouterGuard": Law("Publish connection failure to unresolved slots, retaining the first published outcome.", "connections wake"),
    "network::connection_pool::PoolRefiller": Law("Close the published pool, notify waiters and remove retained connections from metrics.", "connections wake observers"),
    "observability::driver_tracing::RequestSpan": Law("Record the final speculative execution count on this span.", "observers"),
}

# Concrete policies refine the open trait contracts above. A policy callback
# can outlive a request. Its decision is local to its own request session.
NEXT = ("For nonserial consistency, retry the next target after stream ID exhaustion or bootstrapping. "
        "For broken connection, overload, ServerError or TruncateError do so only when idempotent. "
        "These cases do not spend the allowances below. Stop on all unlisted failures. ")
bind("DefaultRetrySession", "decide_should_retry",
     "Serial and LocalSerial always stop. " + NEXT +
     "Unavailable retries next. ReadTimeout retries same when received >= required and no data was present. "
     "WriteTimeout retries same only for idempotent BatchLog. Each of those three cases spends its own single allowance, "
     "then stops on recurrence until reset. Never change consistency.", "policy")
bind("DowngradingConsistencyRetrySession", "decide_should_retry",
     "For Serial and LocalSerial retry next on Unavailable and stop otherwise, preserving the allowance. " + NEXT +
     "With the shared allowance spent, stop. Otherwise spend it on Unavailable and reduce by alive count, "
     "on ReadTimeout with received < required and reduce by received count, or with sufficient responses "
     "and no data retry same. Spend it on any idempotent WriteTimeout. Ignore Simple or Batch with received > 0, "
     "reduce UnloggedBatch by received, retry BatchLog on the same target and stop otherwise. "
     "Reduction retries the same target at Three for count >= 3, Two for 2, One for 1 or remaining EachQuorum cases, "
     "and stops otherwise. Other retries preserve consistency.", "policy")
bind("FallthroughRetrySession", "decide_should_retry", "Always return DontRetry without spending any allowance.")
bind("DefaultPolicy", "pick fallback",
     "Prefer an eligible known leader for global keyspaces except at ONE and LOCAL_ONE, then eligible replicas in "
     "the preferred rack and datacenter. With a preferred datacenter, use remote nodes only with failover enabled. "
     "Keep LWT replica ordering deterministic before latency penalties. Defer expensive selection to fallback. "
     "Try connected replicas, then connected nodes and finally enabled nodes. Defer slow targets when latency "
     "awareness applies.", "policy rng clock observers")
bind("SingleTargetLoadBalancingPolicy", "pick",
     "Keep the specified shard. Return the supplied node directly, look up by host ID or choose the first matching socket address. "
     "Return None and allow a rate-limited warning on a miss.", "observers clock")
bind("SingleTargetLoadBalancingPolicy", "fallback", "Return an empty plan.")
bind("SimpleSpeculativeExecutionPolicy PercentileSpeculativeExecutionPolicy", "max_retry_count",
     "Return the configured maximum number of additional attempts.")
bind("SimpleSpeculativeExecutionPolicy", "retry_interval", "Return the exact configured delay.")
bind("PercentileSpeculativeExecutionPolicy", "retry_interval",
     "Use the configured percentile of observed latency in milliseconds. On missing data or histogram error warn and use 100 ms.", "observers")
bind("SimpleTimestampGenerator", "next_timestamp", "Return wall time in microseconds since the Unix epoch.", "clock", "Time is at or after the Unix epoch and fits i64 microseconds.")
bind("MonotonicTimestampGenerator", "next_timestamp",
     "Atomically issue max(current wall time in microseconds, last issued + 1). Before the Unix epoch use last issued + 1. Apply the configured warning schedule to excessive drift.",
     "clock policy observers", "The next timestamp fits i64.")
bind("AcceptAllHostFilter", "accept", "Always return true.")
bind("DcHostFilter", "accept", "Return true exactly for a present datacenter matching the configured string.")
bind("AllowListHostFilter", "accept", "Accept untranslatable addresses and exactly the translatable addresses in the resolved set.")
bind("AddressMap", "translate_address",
     "Return the socket address associated with the untranslated address.", failure="Return NoRuleForAddress on a miss.")
bind("AddressStrings", "translate_address",
     "Scan in iteration order, skipping malformed source addresses. Parse the destination of the first matching source.",
     failure="Return InvalidAddressInRule for a malformed selected destination and NoRuleForAddress for a miss.")
bind("CDCPartitionerHasher", "write", "Retain up to the first eight bytes across writes. Ignore all later bytes.", "hasher")
bind("CDCPartitionerHasher", "finish", "Interpret the first eight bytes as signed big endian. For fewer bytes return the minimum token.")
bind("Murmur3PartitionerHasher", "write", "Extend the Cassandra Murmur3 input in byte order, retaining an incomplete 16-byte tail.", "hasher")
bind("Murmur3PartitionerHasher", "finish",
     "Return the first signed lane of the Cassandra Murmur3 x64 128-bit hash, zero seed, with sign-extended tail bytes.")
bind("PartitionerHasherAny", "write", "Extend the active CDC or Murmur3 state without changing the tag.", "hasher")
bind("PartitionerHasherAny", "finish", "Return exactly the active CDC or Murmur3 hasher's token.")
bind("CqlTimeuuid", "eq cmp partial_cmp",
     "Compare the 60-bit timestamp first, then bytes 8 through 15 lexicographically as signed bytes. Ignore the version nibble. Equality means both keys match.")
bind("Node", "eq", "Return true exactly when both nodes have the same host UUID.")
bind("CqlVarint CqlVarintBorrowed", "eq", "Compare signed values ignoring redundant leading sign bytes. Empty is distinct from zero.")
bind("CqlTimeuuid Node CqlVarint CqlVarintBorrowed", "hash",
     "Hash only the equality key, respectively timestamp and signed low bytes, host UUID, or normalized integer bytes.", "hasher callbacks")


def constant(owner, item):
    if item == "OPCODE":
        return Law("Opcode for the serialized message. Startup 1, Options 5, Query 7, Prepare 9, Execute 10, Register 11, Batch 13, AuthResponse 15.")
    if owner == "scylla_cql::frame::flag":
        value = {"COMPRESSION": 1, "TRACING": 2, "CUSTOM_PAYLOAD": 4, "WARNING": 8}[item]
    elif owner == "scylla_cql::frame::request::options":
        value = repr("4.0.0" if item == "DEFAULT_CQL_PROTOCOL_VERSION" else item)
    else:
        value = {
            "EMPTY": "zero encoded cells and zero payload bytes",
            "DEFAULT_MAX_CAPACITY": 128,
            "EPHEMERAL_PORT_RANGE": "49152 through 65535 inclusive",
            "MIN": "i64::MIN milliseconds", "MAX": "i64::MAX milliseconds",
            "SCYLLA_LWT_ADD_METADATA_MARK_EXTENSION": "'SCYLLA_LWT_ADD_METADATA_MARK'",
            "LWT_OPTIMIZATION_META_BIT_MASK_KEY": "'LWT_OPTIMIZATION_META_BIT_MASK'",
        }[item]
    return Law(f"Compile-time value equals {value}.")


# Non-derived implementations and defaults whose choices affect wire behavior.
bind("PreparedStatement", "clone",
     "Share the preparation and metadata, copy configuration, page size and partitioner, and clear prepare tracing IDs on the clone.")
bind("Batch", "default", "Start a logged batch with zero statements and no overrides.")
bind("PoolSize", "default", "Request exactly one connection per shard.")
bind("FrameParams", "default", "Use protocol version 4 with zero flags and stream ID zero.")
bind("QueryParameters", "default", "Use LocalQuorum with no serial consistency, timestamp, page size or paging token. Request metadata and send zero values.")
bind("Consistency", "default", "Use LocalQuorum.")
bind("PageSize", "default", "Use 5000 rows.")
bind("PartitionerName", "default", "Select Murmur3.")
bind("PagingState", "default", "Start before the first page with no paging token.")
bind("ShardAwarePortRange", "default", "Use the inclusive range 49152 through 65535.")
bind("SerializedValues", "default", "Return zero cells and zero encoded bytes.")
bind("MaybeUnset", "default", "Return Unset for every payload type.")
bind("DefaultPolicy DefaultPolicyBuilder", "default",
     "Enable token awareness and replica shuffling. Inherit locality. Disable datacenter failover and latency filtering.")
bind("InFlightRequests", "default", "Open admission with zero active requests.")
bind("SharedPlan", "next", "Advance the underlying iterator while holding the shared lock. Each yielded entry is consumed by one caller.", "cursor callbacks", "The plan mutex is not poisoned.")
bind("Plan", "next",
     "Use pick once then fallback, including when pick deferred. Supply a random shard if unknown. "
     "On the first target's host skip later unknown shards and repeats of the first resolved shard. "
     "Keep distinct explicit shards. Return None on exhaustion.",
     "cursor callbacks rng observers")
bind("ByteIterator", "next",
     "Yield the next field slice, preserving CQL null for length-prefixed fields. Return None on exhaustion.",
     "cursor", failure="The item carries the low-level length or truncation error.")
bind("RowIterator", "next nth",
     "Consume in metadata order and yield the requested remaining row, column, collection item or key/value pair. None denotes exhaustion.",
     "cursor callbacks", failure="Report the failing cell, nested type or malformed row as an item error.")
bind("UdtIterator", "next",
     "Consume one field specification. Pair it with None for missing, Some(None) for null or Some(Some(bytes)) for a value. End when no fields remain.",
     "cursor", failure="Retain the field specification alongside the item decode error.")
bind("SerializedValuesIterator", "next", "Read the next encoded cell as Null, Unset or Value, preserving payload bytes. None denotes exhaustion.", "cursor")
