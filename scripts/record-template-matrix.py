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
UI_BINARY = FIXTURES / "UiProbe"
UI_PROBE = FIXTURES / "UiProbe.app"
AUDIO_PROBE = FIXTURES / "AudioProbe"
COREDATA_PROBE = FIXTURES / "CoreDataProbe"
COREAI_PROBE = FIXTURES / "CoreAIProbe"
COREAI_MODELC = FIXTURES / "CoreAIProbe.mlmodelc"
FOUNDATION_PROBE = FIXTURES / "FoundationModelsProbe"
METAL_GAME_PROBE = FIXTURES / "MetalGameProbe"
LEAK_PROBE = FIXTURES / "LeakProbe"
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
            "-o",
            str(UI_BINARY),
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
    subprocess.run(
        [
            "swiftc",
            "-O",
            "-swift-version",
            "5",
            "-o",
            str(COREDATA_PROBE),
            str(FIXTURES / "CoreDataProbe.swift"),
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
            str(COREAI_PROBE),
            str(FIXTURES / "CoreAIProbe.swift"),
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
            str(METAL_GAME_PROBE),
            str(FIXTURES / "MetalGameProbe.swift"),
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
            str(FOUNDATION_PROBE),
            str(FIXTURES / "FoundationModelsProbe.swift"),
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
            str(LEAK_PROBE),
            str(FIXTURES / "LeakProbe.swift"),
            str(FIXTURES / "leak_helper.c"),
        ],
        check=True,
    )
    shutil.rmtree(COREAI_MODELC, ignore_errors=True)
    subprocess.run(
        [
            "xcrun",
            "coremlcompiler",
            "compile",
            str(FIXTURES / "CoreAIProbe.mlmodel"),
            str(FIXTURES),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    for binary in [PROBE, UI_BINARY, AUDIO_PROBE, COREDATA_PROBE, COREAI_PROBE, FOUNDATION_PROBE, METAL_GAME_PROBE, LEAK_PROBE]:
        subprocess.run(
            [
                "codesign",
                "--force",
                "--sign",
                "-",
                "--entitlements",
                str(FIXTURES / "entitlements.plist"),
                str(binary),
            ],
            check=True,
            stdout=subprocess.DEVNULL,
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
    subprocess.run(["codesign", "--force", "--sign", "-", "--entitlements", str(FIXTURES / "entitlements.plist"), str(app)], check=False, stdout=subprocess.DEVNULL)
    subprocess.run(["cargo", "build"], cwd=ROOT, check=True)

    requested = {arg.lower() for arg in sys.argv[1:]}
    templates = [
        template
        for template in TEMPLATES
        if not requested or template.lower() in requested or slug(template) in requested
    ]
    ui_templates = {"Animation Hitches", "App Launch", "SwiftUI"}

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
        if template == "Audio System Trace":
            probe = AUDIO_PROBE
        elif template == "Data Persistence":
            probe = COREDATA_PROBE
        elif template == "Core AI":
            probe = COREAI_PROBE
        elif template == "Foundation Models":
            probe = FOUNDATION_PROBE
        elif template == "Leaks":
            probe = LEAK_PROBE
        elif template == "Game Performance Overview":
            probe = METAL_GAME_PROBE
        elif template in ui_templates:
            probe = UI_PROBE
        else:
            probe = PROBE
        cmd[cmd.index(str(PROBE))] = str(probe)
        if template == "Game Performance Overview":
            cmd[cmd.index("2s")] = "4s"
        elif template == "Leaks":
            cmd[cmd.index("2s")] = "12s"
            cmd[cmd.index("2.5")] = "12.5"
        if template == "Core AI" and COREAI_MODELC.is_dir():
            cmd.extend([str(COREAI_MODELC), "gpu"])
        httpd = None
        if template == "Network":
            httpd = subprocess.Popen(
                [
                    "python3",
                    "-m",
                    "http.server",
                    "49322",
                    "--bind",
                    "127.0.0.1",
                    "--directory",
                    str(FIXTURES),
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(0.3)
        started = time.time()
        try:
            rc, record_log = run(cmd, timeout=35)
        finally:
            if httpd is not None:
                httpd.terminate()
                try:
                    httpd.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    httpd.kill()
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
