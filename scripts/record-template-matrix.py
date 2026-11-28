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
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"
OUT = FIXTURES / "template-matrix"
PROBE = FIXTURES / "PerfProbe"
UI_PROBE = FIXTURES / "UiProbe.app" / "Contents" / "MacOS" / "UiProbe"
AUDIO_PROBE = FIXTURES / "AudioProbe"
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
    subprocess.run(
        [
            "swiftc",
            "-O",
            "-swift-version",
            "5",
            "-o",
            str(PROBE),
            str(FIXTURES / "PerfProbe.swift"),
        ],
        check=True,
    )
    subprocess.run(
        [
            "swiftc",
            "-O",
            "-swift-version",
            "5",
            "-parse-as-library",
            "-o",
            str(UI_PROBE),
            str(FIXTURES / "UiProbe.swift"),
        ],
        check=True,
    )
    subprocess.run(
        [
            "swiftc",
            "-O",
            "-swift-version",
            "5",
            "-o",
            str(AUDIO_PROBE),
            str(FIXTURES / "AudioProbe.swift"),
        ],
        check=True,
    )
    app = FIXTURES / "UiProbe.app"
    macos = app / "Contents" / "MacOS"
    macos.mkdir(parents=True, exist_ok=True)
    shutil.copy2(FIXTURES / "UiProbe", macos / "UiProbe")
    (app / "Contents" / "Info.plist").write_text("""<?xml version=\"1.0\" encoding=\"UTF-8\"?>
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">
<plist version=\"1.0\"><dict>
<key>CFBundleExecutable</key><string>UiProbe</string>
<key>CFBundleIdentifier</key><string>dev.aitrace.UiProbe</string>
<key>CFBundleName</key><string>UiProbe</string>
<key>CFBundlePackageType</key><string>APPL</string>
<key>CFBundleVersion</key><string>1</string>
<key>LSMinimumSystemVersion</key><string>13.0</string>
<key>NSPrincipalClass</key><string>NSApplication</string>
</dict></plist>
""")
    subprocess.run(["codesign", "--force", "--sign", "-", str(app)], check=False, stdout=subprocess.DEVNULL)
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)

    requested = {arg.lower() for arg in sys.argv[1:]}
    templates = [
        template
        for template in TEMPLATES
        if not requested or template.lower() in requested or slug(template) in requested
    ]
    ui_templates = {"Animation Hitches", "App Launch", "Game Performance Overview", "SwiftUI"}

    report = []
    for template in templates:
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
        probe = AUDIO_PROBE if template == "Audio System Trace" else UI_PROBE if template in ui_templates else PROBE
        cmd[cmd.index(str(PROBE))] = str(probe)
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
