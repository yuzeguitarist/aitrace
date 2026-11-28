#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "compiling PerfProbe"
swiftc -O -swift-version 5 -o fixtures/PerfProbe fixtures/PerfProbe.swift

echo "recording Time Profiler fixture"
rm -rf fixtures/cpu.trace
xcrun xctrace record \
  --template 'Time Profiler' \
  --time-limit 4s \
  --output fixtures/cpu.trace \
  --launch -- "$PWD/fixtures/PerfProbe" 4

if [[ "${AITRACE_FIXTURE_SYSTEM:-0}" == "1" ]]; then
  echo "recording System Trace fixture (large; optional)"
  rm -rf fixtures/system.trace
  xcrun xctrace record \
    --template 'System Trace' \
    --time-limit 2s \
    --output fixtures/system.trace \
    --launch -- "$PWD/fixtures/PerfProbe" 2
fi

echo "generated fixtures/cpu.trace"
