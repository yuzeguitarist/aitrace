#!/usr/bin/env python3
"""End-to-end validate inspect/summary/drill/raw for recorded template fixtures."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
MATRIX = ROOT / "fixtures" / "template-matrix"
AITRACE = ROOT / "target" / "debug" / "aitrace"
CACHE = MATRIX / "cache"


def run(cmd: list[str], timeout: int, env: dict[str, str]) -> dict:
    started = time.time()
    try:
        proc = subprocess.run(
            cmd,
            cwd=ROOT,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=timeout,
        )
        return {
            "rc": proc.returncode,
            "seconds": round(time.time() - started, 2),
            "stdout": proc.stdout,
            "stderr": proc.stderr,
        }
    except subprocess.TimeoutExpired as err:
        return {
            "rc": "timeout",
            "seconds": round(time.time() - started, 2),
            "stdout": err.stdout or "",
            "stderr": err.stderr or "",
        }


def first_preset(inspect_out: str) -> str | None:
    match = re.search(r"aitrace summary \$TRACE --preset ([a-z-]+)", inspect_out)
    return match.group(1) if match else None


def main() -> None:
    env = os.environ.copy()
    env["AITRACE_CACHE_DIR"] = str(CACHE)
    env.setdefault("AITRACE_XCTRACE_TIMEOUT_SECS", "20")
    report = []
    for trace in sorted(MATRIX.glob("*.trace")):
        item = {"template": trace.stem}
        inspect = run([str(AITRACE), "inspect", str(trace), "--limit", "120"], 25, env)
        item["inspect"] = {"rc": inspect["rc"], "seconds": inspect["seconds"], "bytes": len(inspect["stdout"])}
        if inspect["rc"] != 0:
            item["error"] = (inspect["stderr"] or inspect["stdout"]).strip()[:300]
            report.append(item)
            print(f"{trace.stem}: inspect failed", flush=True)
            continue

        preset = first_preset(inspect["stdout"])
        item["preset"] = preset
        if preset:
            summary = run(
                [
                    str(AITRACE),
                    "summary",
                    str(trace),
                    "--preset",
                    preset,
                    "--run",
                    "latest",
                    "--budget",
                    "1200",
                ],
                70,
                env,
            )
            item["summary"] = {
                "rc": summary["rc"],
                "seconds": summary["seconds"],
                "bytes": len(summary["stdout"]),
                "indexed_rows": int(re.search(r"ir: (\d+)", summary["stdout"]).group(1)) if re.search(r"ir: (\d+)", summary["stdout"]) else None,
                "findings": int(re.search(r"sf: (\d+)", summary["stdout"]).group(1)) if re.search(r"sf: (\d+)", summary["stdout"]) else None,
            }
            evidence = re.search(r"\b([a-z]+:\d+:\d+:\d+)\b", summary["stdout"])
            if evidence:
                ev = evidence.group(1)
                drill = run(
                    [str(AITRACE), "drill", str(trace), ev, "--depth", "2", "--budget", "900"],
                    20,
                    env,
                )
                raw = run(
                    [str(AITRACE), "raw", str(trace), ev, "--context", "1", "--budget", "1000"],
                    20,
                    env,
                )
                item["drill"] = {"rc": drill["rc"], "seconds": drill["seconds"], "bytes": len(drill["stdout"])}
                item["raw"] = {"rc": raw["rc"], "seconds": raw["seconds"], "bytes": len(raw["stdout"]), "kind": re.search(r"rk: (\w+)", raw["stdout"]).group(1) if re.search(r"rk: (\w+)", raw["stdout"]) else None}
        report.append(item)
        (MATRIX / "validation-report.json").write_text(json.dumps(report, indent=2))
        print(f"{trace.stem}: {item.get('summary', {}).get('rc')} rows={item.get('summary', {}).get('indexed_rows')} findings={item.get('summary', {}).get('findings')}", flush=True)

    (MATRIX / "validation-report.json").write_text(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
