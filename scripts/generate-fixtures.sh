#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

echo "compiling PerfProbe"
swiftc -O -o fixtures/PerfProbe fixtures/PerfProbe.swift

echo "recording Time Profiler fixture"
rm -rf fixtures/cpu.trace
xcrun xctrace record \
  --template 'Time Profiler' \
  --time-limit 4s \
  --output fixtures/cpu.trace \
  --launch -- "$PWD/fixtures/PerfProbe" 4

echo "recording Allocations fixture"
rm -rf fixtures/alloc.trace
xcrun xctrace record \
  --template 'Allocations' \
  --time-limit 3s \
  --output fixtures/alloc.trace \
  --launch -- "$PWD/fixtures/PerfProbe" 3

echo "generated fixtures/cpu.trace and fixtures/alloc.trace"
