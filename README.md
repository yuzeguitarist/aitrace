# aitrace

`aitrace` is an AI-first analyzer for Apple Instruments `.trace` bundles. It keeps noisy `xctrace` XML out of the model context, builds a local SQLite evidence cache, and prints compact deterministic output that agents can act on directly.

```text
.trace -> local compressed evidence cache -> compact diagnosis -> drill/raw only for proof
```

The parser is schema-column aware: it uses each exported table's column mnemonics rather than raw XML engineering types, so repeated types such as bytes in/out, packet directions, actor/task fields, and file arguments remain distinct. Domain views cover CPU, memory, animation/SwiftUI, diagnostics/thread state, file, network, GPU/Metal/Core AI, audio, power, launch, Swift Concurrency, Core Data, logging, energy, hangs, and points of interest; unknown future schemas still fall back to deterministic generic rows.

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
aitrace summary Deck.trace --run latest
aitrace diagnose Deck.trace --target Deck --repo .
```

Then copy the `next` command block from the output. The first line assigns `TRACE`; the following drill command uses it:

```bash
TRACE=Deck.trace
aitrace drill $TRACE c:1:14:6 --budget 1000
```

Use `raw` only when exact nearby evidence is required:

```bash
aitrace raw Deck.trace c:1:14:6 --context 4 --budget 2500
```

`summary` auto-selects the best view for the Instruments template; use `inspect` only when you need alternatives or schema details:

```bash
aitrace inspect Deck.trace
aitrace summary Deck.trace --preset memory --target Deck --run latest
```

The index is automatic. Do not run `index`, `find`, or `export` in the normal AI loop; they are hidden advanced/debug commands.

## Agent instructions

Put this in `AGENTS.md` or equivalent project instructions:

```md
When analyzing Apple Instruments `.trace` bundles:

1. Never run `xcrun xctrace` directly and never paste exported XML into the model.
2. If the machine setup is unknown, run `aitrace doctor`.
3. Start with `aitrace summary TRACE.trace --run latest`; it auto-selects the best view. Run `inspect` only if output is empty or you need another view.
4. For CPU/performance analysis, run `aitrace diagnose TRACE.trace --target APP --repo .` after summary.
5. Copy the whole `next` command block exactly, including its `TRACE=...` assignment; evidence IDs in those commands are already concrete.
6. Evidence IDs such as `c:1:14:6` are opaque copyable tokens. Do not parse or invent them.
7. Use `drill` for aggregated hotspot context. Use `raw` only when exact row/XML evidence is necessary.
```

## Compact output contract

Compact AI output is the default. It is YAML-compatible, but uses compact evidence IDs, repeated-field elimination, self-describing pipe tables, and copyable command blocks. The compression is semantic: repeated values are stated once, while exact evidence remains available through `drill`/`raw`.

Important fields use readable names: `trace`, `template`, `preset`, `run`, `coverage`, `findings`, and `next`. Coverage is inline, for example:

```text
coverage: rows=5423 shown=8 budget=1200 system_rows=hidden
```

Finding lists are pipe tables. Uniform values are hoisted into metadata lines such as `schema=time-profile` or `thread=main`; the header names the remaining columns (`severity|title|score|ms|evidence|detail`). Columns that merely duplicate another visible value are omitted, escaped pipes are written as `\|`, and `evidence` remains the exact opaque token for `drill`/`raw`.

Inspect schema tables use `run|tables|schema` (plus `name` when present). Repeated table indexes are compressed as comma lists/ranges such as `14,16-18`; no information is lost because every original index remains visible.

Evidence IDs are positional and preset-coded: `c:1:14:6` means CPU preset, run 1, table 14, row 6. Treat them as opaque. Legacy IDs such as `ev:cpu:run1:table14:row6` remain accepted as input.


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

For a broader local compatibility matrix:

```bash
python3 scripts/record-template-matrix.py
python3 scripts/record-template-matrix.py swiftui animation-hitches app-launch  # selected rebuild
python3 scripts/validate-template-matrix.py                                    # end-to-end summary/drill/raw matrix
```

This attempts every macOS-visible Instruments template, saves local traces/logs/inspect output under the ignored `fixtures/template-matrix/` directory, and writes `report.json`. Some templates are expectedly unsupported or incomplete in a macOS VM (for example Power Profiler, Processor Trace, RealityKit, hardware CPU counters, and allocation-family recording hangs); `aitrace` surfaces their embedded run-issue messages instead of failing silently. The matrix still exercises their inspect/error path, while supported templates are validated through summary, drill, and raw evidence.

## Release

```bash
git tag v0.3.0
git push origin v0.3.0
```

GitHub Actions builds precompiled macOS binaries for Apple Silicon and Intel.

## License

MIT © 2026 Yuze Pan
