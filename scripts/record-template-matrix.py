#!/usr/bin/env python3
"""Record local xctrace template fixtures and inspect them with aitrace.

Generated traces/logs/report are local-only artifacts under fixtures/template-matrix/.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"
OUT = FIXTURES / "template-matrix"
PROBE = FIXTURES / "PerfProbe"
AITRACE = ROOT / "target" / "debug" / "aitrace"

TEMPLATES = [
    "Activity Monitor",
    "Allocations",
    "Animation Hitches",
    "App Launch",
    "Audio System Trace",
    "CPU Counters",
    "CPU Profiler",
    "Core AI",
    "Data Persistence",
    "File Activity",
    "Foundation Models",
    "Game Memory",
    "Game Performance",
    "Game Performance Overview",
    "Leaks",
    "Logging",
    "Metal System Trace",
    "Network",
    "Power Profiler",
    "Processor Trace",
    "RealityKit Trace",
    "Swift Concurrency",
    "SwiftUI",
    "System Trace",
    "Time Profiler",
]


def run(cmd: list[str], timeout: int) -> tuple[int | str, str]:
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        output, _ = proc.communicate(timeout=timeout)
        return proc.returncode, output
    except subprocess.TimeoutExpired:
        try:
            proc.send_signal(signal.SIGINT)
            output, _ = proc.communicate(timeout=8)
            return "timeout-interrupted", output
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            output, _ = proc.communicate()
            return "timeout", output


def slug(template: str) -> str:
    return template.lower().replace(" ", "-")


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    compile_cmd = [
        "swiftc",
        "-O",
        "-swift-version",
        "5",
        "-o",
        str(PROBE),
        str(FIXTURES / "PerfProbe.swift"),
    ]
    subprocess.run(compile_cmd, check=True)
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)

    report = []
    for template in TEMPLATES:
        name = slug(template)
        trace = OUT / f"{name}.trace"
        shutil.rmtree(trace, ignore_errors=True)
        cmd = [
            "xcrun",
            "xctrace",
            "record",
            "--template",
            template,
            "--time-limit",
            "2s",
            "--no-prompt",
            "--output",
            str(trace),
            "--launch",
            "--",
            str(PROBE),
            "2.5",
        ]
        started = time.time()
        rc, record_log = run(cmd, timeout=35)
        elapsed = round(time.time() - started, 2)
        (OUT / f"{name}.record.log").write_text(record_log)

        item = {
            "template": template,
            "record_rc": rc,
            "record_seconds": elapsed,
            "trace_exists": trace.is_dir(),
            "trace_bytes": sum(p.stat().st_size for p in trace.rglob("*") if p.is_file()) if trace.is_dir() else 0,
        }

        if trace.is_dir():
            inspect = subprocess.run(
                [str(AITRACE), "inspect", str(trace), "--limit", "200"],
                cwd=ROOT,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=30,
            )
            (OUT / f"{name}.inspect.yaml").write_text(inspect.stdout)
            (OUT / f"{name}.inspect.err").write_text(inspect.stderr)
            item["inspect_rc"] = inspect.returncode
            item["inspect_bytes"] = len(inspect.stdout.encode())
        report.append(item)
        print(f"{template}: record={rc} trace={item['trace_bytes']} inspect={item.get('inspect_rc')}")

    (OUT / "report.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
