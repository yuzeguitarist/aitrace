# aitrace

`aitrace` is an AI-first analyzer for Apple Instruments `.trace` bundles. It keeps noisy `xctrace` XML out of the model context, builds a local SQLite evidence cache, and prints compact deterministic output that agents can act on directly.

```text
.trace -> local compressed evidence cache -> compact diagnosis -> drill/raw only for proof
```

## Requirements

- macOS
- Xcode command line tools with `xcrun xctrace`

```bash
aitrace doctor
```

## Install

```bash
curl -fsSL https://raw.githubusercontent.com/yuzeguitarist/aitrace/main/install.sh | bash
```

The installer selects the Apple Silicon or Intel release binary, verifies the checksum when available, and installs `aitrace` into a local bin directory.

## Use

Normally an agent only needs this happy path:

```bash
aitrace inspect Deck.trace
aitrace diagnose Deck.trace --target Deck --repo .
```

Then copy the `nx` command from the output. Usually it is a drill command such as:

```bash
aitrace drill Deck.trace c:1:14:6 --budget 900
```

Use `raw` only when exact nearby evidence is required:

```bash
aitrace raw Deck.trace c:1:14:6 --context 4 --budget 2500
```

`summary` remains available when `inspect` recommends a non-CPU view, for example:

```bash
aitrace summary Deck.trace --preset memory --target Deck --run latest
```

The index is automatic. Do not run `index`, `find`, or `export` in the normal AI loop; they are hidden advanced/debug commands.

## Agent instructions

Put this in `AGENTS.md` or equivalent project instructions:

```md
When analyzing Apple Instruments `.trace` bundles:

1. Never run `xcrun xctrace` directly and never paste exported XML into the model.
2. If the machine setup is unknown, run `aitrace doctor`.
3. If the trace contents are unknown, run `aitrace inspect TRACE.trace` and copy one `rn` command.
4. For CPU/performance analysis, run `aitrace diagnose TRACE.trace --target APP --repo .` first.
5. Copy commands from `nx` exactly after expanding placeholders: `$TRACE` is top-level `t`; `$EV` is the sibling `ev` in the same finding.
6. Evidence IDs such as `c:1:14:6` are opaque copyable tokens. Do not parse or invent them.
7. Use `drill` for aggregated hotspot context. Use `raw` only when exact row/XML evidence is necessary.
```

## Compact output contract

Compact AI output is the default. It is YAML-compatible but uses short keys, compact evidence IDs, repeated-field elimination, table compaction, and command placeholders.

Important keys are intentionally easy to infer:

- `t`: trace path
- `k`: output kind
- `ev`: evidence ID
- `nx`: next command
- `f`: findings
- `rca` / `top` / `main`: diagnosis sections

Placeholders:

- `$TRACE` expands to top-level `t`
- `$EV` expands to sibling `ev` in the same finding

Evidence IDs are positional and preset-coded: `c:1:14:6` means CPU preset, run 1, table 14, row 6. Treat them as opaque. Legacy IDs such as `ev:cpu:run1:table14:row6` remain accepted as input.

Inspect schema tables use a pipe-separated compact table with header `r|i|s|n` (run, table index, schema, display name). Empty display names are empty fields.

## Cache

Caches live in `~/Library/Caches/aitrace` by default, falling back to `${TMPDIR}/aitrace-cache` when necessary.

```bash
export AITRACE_CACHE_DIR="$HOME/aitrace-cache"
```

The cache key includes trace content metadata, parser version, and `xctrace` version.

## Development

```bash
cargo fmt
cargo test
cargo clippy --all-targets -- -D warnings
```

Generate local Instruments fixtures on macOS:

```bash
./scripts/generate-fixtures.sh
```

This compiles `fixtures/PerfProbe.swift` and records a real Time Profiler trace with `xctrace`. Set `AITRACE_FIXTURE_SYSTEM=1` to also record a large optional System Trace fixture. Generated `.trace` bundles and binaries are intentionally not committed.

## Release

```bash
git tag v0.3.0
git push origin v0.3.0
```

GitHub Actions builds precompiled macOS binaries for Apple Silicon and Intel.

## License

MIT © 2026 Yuze Pan
