#!/usr/bin/env bash
# Run in the locked proof image. Keep compiler and model evidence separate.
set -euo pipefail
cd /driver
python3 contracts/test_stream_interference.py build/check/interference --lock /workspace/environment/toolchain.lock.json
python3 contracts/test_public_api.py
python3 contracts/public_api.py capture build/check/public
python3 contracts/public_api.py prove build/check/public
if [[ "$1" == full ]]; then
    python3 contracts/public_api.py replay build/check/public
    python3 contracts/public_api.py capture --all-features build/check/public-all
    python3 contracts/public_api.py replay build/check/public-all
    python3 contracts/public_api.py prove build/check/public-all
fi
if [[ "$1" == full ]]; then
    python3 contracts/codec.py build/check --full
else
    python3 contracts/codec.py build/check
fi
