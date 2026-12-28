#!/usr/bin/env bash
# Run in the locked proof image. Keep compiler and model evidence separate.
set -euo pipefail
cd /driver
python3 contracts/test_stream_interference.py build/check/interference --lock /workspace/environment/toolchain.lock.json
python3 contracts/nested_request.py build/check/nested --lock /workspace/environment/toolchain.lock.json
python3 contracts/reader_progress.py build/check/reader --lock /workspace/environment/toolchain.lock.json
python3 contracts/test_reader_progress.py build/check/reader/target
python3 contracts/frames.py build/check
CARGO_PROFILE_DEV_DEBUG=0 python3 contracts/connection_setup.py build/check/setup
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib \
    --features openssl-010,rustls-023 -- network::connection::setup_tests \
    network::connection::deadline_tests::setup_handoff
python3 contracts/pool.py build/check
python3 contracts/metadata.py build/check
python3 contracts/session.py build/check
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib \
    -- metadata_snapshot agreement_tests
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib \
    --features metrics -- network::connection_pool::tests::generations shutdown_tests background_tasks
CARGO_PROFILE_DEV_DEBUG=0 python3 contracts/test_task_registration.py build/check/stable
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib reader_tests
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --test frame_transport
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib query_tests
CARGO_PROFILE_DEV_DEBUG=0 cargo +stable test --locked --target-dir build/check/stable -p scylla --lib -- paging_tests slot_channel
if [[ "$1" == full ]]; then
    CARGO_TARGET_DIR=/driver/build/check/stable python3 contracts/paging_mutations.py build/check/paging/controls
fi
python3 contracts/writer.py build/check/writer --lock /workspace/environment/toolchain.lock.json
python3 contracts/test_public_api.py
python3 contracts/public_api.py capture build/check/public
python3 contracts/public_api.py prove build/check/public
python3 contracts/handoff.py build/check
if [[ "$1" == full ]]; then
    python3 contracts/public_api.py replay build/check/public
    python3 contracts/public_api.py capture --all-features build/check/public-all
    python3 contracts/public_api.py replay build/check/public-all
    python3 contracts/public_api.py prove build/check/public-all
    python3 contracts/handoff.py build/check --all-features
fi
if [[ "$1" == full ]]; then
    python3 contracts/codec.py build/check --full
else
    python3 contracts/codec.py build/check
fi
python3 contracts/scalar_preservation.py build/check/source-object --verifier /workspace
python3 contracts/test_scalar_preservation.py
CARGO_PROFILE_DEV_DEBUG=0 python3 contracts/stream_machine.py build/check/stream-machine --verifier /workspace
python3 contracts/test_stream_machine.py
CARGO_PROFILE_DEV_DEBUG=0 python3 contracts/linkage.py build/check/linkage --verifier /workspace \
    --streams build/check/stream-machine
python3 contracts/test_linkage.py
python3 contracts/extensions.py build/check/extensions
