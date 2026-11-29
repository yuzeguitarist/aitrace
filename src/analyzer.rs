use crate::cache::{self, IndexedRow};
use crate::cli::{OutputFormat, Preset};
use crate::output;
use crate::toc::{self, SchemaRef};
use crate::xctrace;
use anyhow::{bail, Context, Result};
use quick_xml::events::{BytesStart, Event};
use quick_xml::Reader;
use regex::Regex;
use rusqlite::Connection;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;

const RAW_TABLE_STORE_LIMIT_BYTES: usize = 128 * 1024 * 1024;

#[derive(Debug, Serialize)]
struct InspectOutput {
    kind: &'static str,
    trace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    status: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    template: Option<String>,
    runs: Vec<crate::toc::RunRef>,
    schemas: Vec<InspectSchema>,
    available_views: Vec<String>,
    recommended_next: Vec<String>,
}

#[derive(Debug, Serialize)]
struct InspectSchema {
    r: String,
    i: usize,
    s: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    n: Option<String>,
}

#[derive(Debug, Serialize)]
struct IndexOutput {
    kind: &'static str,
    trace: String,
    cache: cache::CacheInfo,
    selected_presets: Vec<String>,
    exported_tables: Vec<ExportedTable>,
    indexed_rows: usize,
    warnings: Vec<String>,
    next_commands: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ExportedTable {
    preset: String,
    run: String,
    table_index: usize,
    schema_name: String,
    evidence: String,
    rows_indexed: usize,
    bytes: usize,
}

#[derive(Debug, Serialize)]
struct SummaryOutput {
    kind: &'static str,
    trace: String,
    preset: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cache_db: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread: Option<String>,
    coverage: Coverage,
    findings: Vec<Finding>,
    next_commands: Vec<String>,
}

#[derive(Debug, Serialize)]
struct DiagnoseOutput {
    kind: &'static str,
    trace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    run: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    target: Option<String>,
    rows: usize,
    #[serde(rename = "cpu_mix")]
    mix: String,
    #[serde(rename = "root_cause")]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    rca: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    top: Vec<String>,
    #[serde(rename = "main_thread")]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    main: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    swift: Vec<String>,
    next: Vec<String>,
}

#[derive(Debug, Serialize)]
struct Coverage {
    indexed_rows_for_preset: usize,
    shown_findings: usize,
    budget_chars: usize,
    hidden_system_frames: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    capped_tables: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    counts: Option<&'static str>,
    #[serde(skip_serializing_if = "String::is_empty")]
    note: String,
}

#[derive(Debug, Serialize, Clone)]
struct Finding {
    id: String,
    severity: &'static str,
    title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread: Option<String>,
    score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    percent_hint: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_ms_hint: Option<f64>,
    schema: String,
    evidence: String,
    excerpt: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    next: String,
}

#[derive(Debug, Serialize)]
struct FindOutput {
    kind: &'static str,
    trace: String,
    query: BTreeMap<String, String>,
    matches: Vec<Finding>,
    next_commands: Vec<String>,
}

#[derive(Debug, Serialize)]
struct DrillOutput {
    kind: &'static str,
    trace: String,
    id: String,
    resolved_evidence: String,
    focus: Option<Finding>,
    nearby_evidence: Vec<RowExcerpt>,
    interpretation_hints: Vec<String>,
    next_commands: Vec<String>,
}

#[derive(Debug, Serialize)]
struct RawOutput {
    kind: &'static str,
    trace: String,
    evidence: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    raw_kind: Option<String>,
    text: String,
    nearby: Vec<RowExcerpt>,
}

#[derive(Debug, Serialize)]
struct RowExcerpt {
    evidence: String,
    row_index: usize,
    score: f64,
    excerpt: String,
}

#[derive(Debug, Clone)]
struct ParsedRow {
    row_index: usize,
    flat_text: String,
}

#[derive(Debug, Clone)]
struct IndexTask {
    preset: Preset,
    schema: SchemaRef,
}

type ExportedRows = (Vec<u8>, Vec<ParsedRow>, bool);
type SchemaExportResult = (SchemaRef, Result<ExportedRows>);

pub fn inspect(trace: PathBuf, format: OutputFormat, limit: usize) -> Result<()> {
    validate_trace(&trace)?;
    let toc_xml = match xctrace::export_toc(&trace) {
        Ok(xml) => xml,
        Err(error) => {
            let issues = xctrace::run_issue_messages(&trace);
            if issues.is_empty() || !error.to_string().contains("run data is missing") {
                return Err(error);
            }
            let output = InspectOutput {
                kind: "aitrace.inspect.v1",
                trace: trace.display().to_string(),
                status: Some("unsupported"),
                note: Some(format!(
                    "no exportable run data; run issues: {}",
                    issues.join(" | ")
                )),
                template: detect_template_name(&trace),
                runs: Vec::new(),
                schemas: Vec::new(),
                available_views: Vec::new(),
                recommended_next: Vec::new(),
            };
            return output::print(format, &output);
        }
    };
    let toc = toc::parse_toc(&toc_xml)?;
    let template = toc
        .template_name
        .clone()
        .or_else(|| detect_template_name(&trace));
    let available_views = available_views(&toc.schemas);
    let available_views = prioritize_views_for_trace(available_views, template.as_deref());
    let runs = toc.runs;
    let mut schemas = toc.schemas;
    schemas.truncate(limit);
    let trace_s = trace.display().to_string();
    let recommended_next = available_views
        .iter()
        .take(4)
        .enumerate()
        .map(|(index, view)| {
            let budget = if view == "energy" || view == "diagnostics" {
                1600
            } else {
                1200
            };
            if index == 0 {
                format!(
                    "aitrace summary {} --run latest --budget {}",
                    shell_quote(&trace),
                    budget
                )
            } else {
                format!(
                    "aitrace summary {} --preset {} --run latest --budget {}",
                    shell_quote(&trace),
                    view,
                    budget
                )
            }
        })
        .collect::<Vec<_>>();
    let output = InspectOutput {
        kind: "aitrace.inspect.v1",
        trace: trace_s.clone(),
        status: None,
        note: None,
        template,
        runs,
        schemas: schemas
            .into_iter()
            .map(|schema| InspectSchema {
                r: schema.run,
                i: schema.table_index,
                s: schema.schema_name,
                n: schema.name,
            })
            .collect(),
        available_views,
        recommended_next,
    };
    output::print(format, &output)
}

pub fn export(trace: PathBuf, xpath: String) -> Result<()> {
    validate_trace(&trace)?;
    let xml = xctrace::export_xpath(&trace, &xpath)?;
    print!("{}", String::from_utf8_lossy(&xml));
    Ok(())
}

pub fn index(
    trace: PathBuf,
    preset: Option<Preset>,
    run: Option<String>,
    force: bool,
    format: OutputFormat,
    limit_rows_per_table: usize,
) -> Result<()> {
    validate_trace(&trace)?;
    let cache_info = cache::db_path_for(&trace, "")?;
    let db_path = PathBuf::from(&cache_info.db_path);
    let conn = cache::open_db(&db_path)?;

    if !force && cache::get_meta(&conn, "complete")?.as_deref() == Some("true") {
        let selected = selected_presets(preset);
        let existing = selected.iter().all(|p| match run.as_deref() {
            Some(run)
                if !run.eq_ignore_ascii_case("all") && !run.eq_ignore_ascii_case("latest") =>
            {
                cache::indexed_preset_run_exists(&conn, *p, run).unwrap_or(false)
            }
            _ => cache::indexed_preset_exists(&conn, *p).unwrap_or(false),
        });
        if existing {
            let row_count = cache::row_count(&conn, None)?;
            let output = IndexOutput {
                kind: "aitrace.index.v1",
                trace: trace.display().to_string(),
                cache: cache_info,
                selected_presets: selected.iter().map(|p| p.as_str().to_string()).collect(),
                exported_tables: Vec::new(),
                indexed_rows: row_count,
                warnings: vec!["cache already exists; use --force to rebuild".to_string()],
                next_commands: default_next_commands(&trace),
            };
            return output::print(format, &output);
        }
    }

    let output = build_index(
        &trace,
        &conn,
        preset,
        run.as_deref(),
        None,
        &cache_info,
        limit_rows_per_table,
        force,
    )?;
    output::print(format, &output)
}

#[allow(clippy::too_many_arguments)]
fn findings_for_preset(
    conn: &Connection,
    trace: &Path,
    preset: Preset,
    resolved_run: Option<&str>,
    target: Option<&str>,
    thread: Option<&str>,
    hide_system: bool,
    limit: usize,
    excerpt_budget: usize,
) -> Result<Vec<Finding>> {
    let findings = if preset == Preset::Cpu {
        let tl = std::time::Instant::now();
        let rows = cache::load_rows_for_preset(
            conn,
            preset,
            resolved_run,
            target,
            thread,
            hide_system,
            250_000,
        )?;
        prof_elapsed("load_rows_cpu", tl);
        let ta = std::time::Instant::now();
        let r = cpu_findings_from_rows(trace, rows, limit, excerpt_budget);
        prof_elapsed("cpu_aggregate", ta);
        r
    } else if preset == Preset::ThreadState {
        let rows = cache::load_rows_for_preset(
            conn,
            preset,
            resolved_run,
            target,
            thread,
            hide_system,
            250_000,
        )?;
        thread_state_findings_from_rows(trace, rows, target, limit, excerpt_budget)
    } else if preset == Preset::Concurrency {
        let rows = cache::load_rows_for_preset(
            conn,
            preset,
            resolved_run,
            target,
            thread,
            hide_system,
            250_000,
        )?;
        concurrency_findings_from_rows(trace, rows, limit, excerpt_budget)
    } else if preset == Preset::Memory {
        let rows =
            cache::load_rows_for_preset(conn, preset, resolved_run, None, thread, false, 250_000)?;
        memory_findings_from_rows(rows, target, limit, excerpt_budget)
    } else if uses_event_aggregation(preset) {
        let rows =
            cache::load_rows_for_preset(conn, preset, resolved_run, None, thread, false, 250_000)?;
        let rows = if let Some(target) = target {
            rows.into_iter()
                .filter(|row| row_matches_target_process(&row.flat_text, target))
                .collect()
        } else {
            rows
        };
        if preset == Preset::Network {
            network_findings_from_rows(rows, limit, excerpt_budget)
        } else {
            event_findings_from_rows(preset, rows, limit, excerpt_budget)
        }
    } else if preset == Preset::CpuCounters {
        let mut rows = cache::load_rows_for_preset(
            conn,
            preset,
            resolved_run,
            target,
            thread,
            hide_system,
            500_000,
        )?;
        rows.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then(a.row_index.cmp(&b.row_index))
        });
        rows.truncate(limit);
        findings_from_rows(preset, trace, rows, excerpt_budget)
    } else {
        let target_filter = if preset == Preset::Memory || preset == Preset::Health {
            None
        } else {
            target
        };
        let rows = cache::load_top_rows(
            conn,
            preset,
            resolved_run,
            target_filter,
            thread,
            hide_system,
            limit,
        )?;
        findings_from_rows(preset, trace, rows, excerpt_budget)
    };
    Ok(findings)
}

#[allow(clippy::too_many_arguments)]
pub fn summary(
    trace: PathBuf,
    preset: Option<Preset>,
    run: Option<String>,
    target: Option<String>,
    thread: Option<String>,
    budget: usize,
    limit: usize,
    hide_system: bool,
    no_auto_index: bool,
    format: OutputFormat,
) -> Result<()> {
    let preset = match preset {
        None | Some(Preset::Overview) => auto_preset_for_trace(&trace)?,
        Some(preset) => preset,
    };
    let ts = std::time::Instant::now();
    let (conn, cache_info, resolved_run) =
        ensure_index_for(&trace, Some(preset), no_auto_index, run.as_deref())?;
    prof_elapsed("ensure_index_for", ts);
    let tf = std::time::Instant::now();
    let target = if preset == Preset::Memory {
        target.or_else(|| cache::get_meta(&conn, "target_name").ok().flatten())
    } else {
        target
    };
    let excerpt_budget = budget / limit.max(1).max(2);
    let findings = findings_for_preset(
        &conn,
        &trace,
        preset,
        resolved_run.as_deref(),
        target.as_deref(),
        thread.as_deref(),
        hide_system,
        limit,
        excerpt_budget,
    )?;
    prof_elapsed("findings_for_preset", tf);
    let indexed_rows = cache::row_count_scoped(&conn, Some(preset), resolved_run.as_deref())?;
    let truncated_tables =
        cache::meta_entries_with_prefix(&conn, &format!("truncated:{}:", preset.as_str()))?
            .into_iter()
            .filter(|(key, value)| {
                value == "true"
                    && resolved_run.as_deref().is_none_or(|run| {
                        key.split(':')
                            .nth(2)
                            .is_some_and(|table_run| table_run == run)
                    })
            })
            .count();
    let empty = findings.is_empty();
    let note = if empty && indexed_rows == 0 {
        let template = detect_template_name(&trace);
        let mut note = match preset {
            Preset::Ai if template.as_deref() == Some("Foundation Models") => "no Foundation Models rows captured; the runtime may be unavailable or deviceNotEligible on this machine".to_string(),
            Preset::Ai => "no Core AI hardware rows captured; workload may be CPU-only or ANE/GPU AI instrumentation unsupported".to_string(),
            Preset::Audio => "no audio rows captured; this machine may have no active audio device/stream".to_string(),
            Preset::Ui => "no UI/SwiftUI rows captured; workload may be inactive or this Instruments/Xcode build may have empty SwiftUI instrumentation".to_string(),
            _ => "no rows captured for this preset; run inspect and choose another available view".to_string(),
        };
        let issues = xctrace::run_issue_messages(&trace);
        if !issues.is_empty() {
            note.push_str(&format!("; run issues: {}", issues.join(" | ")));
        }
        note
    } else if empty {
        "rows exist but filters hid them; retry without target/thread or inspect other views"
            .to_string()
    } else {
        String::new()
    };
    let mut next_commands = findings
        .iter()
        .take(3)
        .map(|f| {
            format!(
                "aitrace drill {} {} --budget 1000",
                shell_quote(&trace),
                f.evidence
            )
        })
        .collect::<Vec<_>>();
    if empty {
        match preset {
            Preset::Ai => {
                next_commands.push(format!(
                    "aitrace summary {} --preset gpu --run latest --budget 1200",
                    shell_quote(&trace)
                ));
                next_commands.push(format!(
                    "aitrace summary {} --preset cpu --run latest --budget 1200",
                    shell_quote(&trace)
                ));
            }
            Preset::Ui => next_commands.push(format!(
                "aitrace summary {} --preset animation --run latest --budget 1200",
                shell_quote(&trace)
            )),
            _ => {}
        }
        next_commands.push(format!("aitrace inspect {}", shell_quote(&trace)));
    }
    let mut output = SummaryOutput {
        kind: "aitrace.summary.v1",
        trace: trace.display().to_string(),
        preset: preset.as_str().to_string(),
        run: resolved_run,
        cache_db: if format == OutputFormat::Json {
            Some(cache_info.db_path)
        } else {
            None
        },
        target,
        thread,
        coverage: Coverage {
            indexed_rows_for_preset: indexed_rows,
            shown_findings: findings.len(),
            budget_chars: budget,
            hidden_system_frames: if hide_system { "hidden" } else { "shown" },
            capped_tables: (truncated_tables > 0).then_some(truncated_tables),
            counts: (truncated_tables > 0).then_some("lower-bound"),
            note,
        },
        next_commands,
        findings,
    };
    trim_summary_to_budget(&mut output, budget, format);
    output::print(format, &output)
}

#[allow(clippy::too_many_arguments)]
pub fn diagnose(
    trace: PathBuf,
    target: Option<String>,
    run: String,
    repo: Option<PathBuf>,
    budget: usize,
    limit: usize,
    hide_system: bool,
    no_auto_index: bool,
    format: OutputFormat,
) -> Result<()> {
    let run_filter = if run.eq_ignore_ascii_case("all") {
        None
    } else {
        Some(run.as_str())
    };
    let (conn, _, resolved_run) =
        ensure_index_for(&trace, Some(Preset::Cpu), no_auto_index, run_filter)?;
    let unfiltered_rows = cache::load_rows_for_preset(
        &conn,
        Preset::Cpu,
        resolved_run.as_deref(),
        target.as_deref(),
        None,
        false,
        250_000,
    )?;
    let mix = cpu_mix_line(&unfiltered_rows);
    let rows = if hide_system {
        unfiltered_rows
            .into_iter()
            .filter(|row| !cache::is_obvious_system_row(row))
            .collect::<Vec<_>>()
    } else {
        unfiltered_rows
    };
    let indexed_rows = cache::row_count_scoped(&conn, Some(Preset::Cpu), resolved_run.as_deref())?;
    let aggs = cpu_aggs_from_rows(&rows);
    let top_aggs = aggs.iter().take(limit.max(1)).collect::<Vec<_>>();
    let main_aggs = aggs
        .iter()
        .filter(|agg| {
            is_main_thread(agg.thread.as_deref(), &agg.first_excerpt) && agg.total_weight >= 16.7
        })
        .take(limit.max(1))
        .collect::<Vec<_>>();
    let mut top = top_aggs
        .iter()
        .map(|agg| compact_cpu_line(agg, repo.as_deref(), false))
        .collect::<Result<Vec<_>>>()?;
    let mut main = main_aggs
        .iter()
        .map(|agg| compact_cpu_line(agg, repo.as_deref(), true))
        .collect::<Result<Vec<_>>>()?;
    main.retain(|line| !top.contains(line));
    dedupe_lines_by_evidence(&mut top);
    let top_evidence = top
        .iter()
        .filter_map(|line| evidence_from_line(line))
        .collect::<BTreeSet<_>>();
    main.retain(|line| {
        evidence_from_line(line)
            .map(|evidence| !top_evidence.contains(&evidence))
            .unwrap_or(true)
    });
    dedupe_lines_by_evidence(&mut main);
    let mut swift = swift_signal_lines(&aggs, limit.clamp(2, 6));
    let prior_evidence = top
        .iter()
        .chain(main.iter())
        .filter_map(|line| evidence_from_line(line))
        .collect::<BTreeSet<_>>();
    swift.retain(|line| {
        evidence_from_line(line)
            .map(|evidence| !prior_evidence.contains(&evidence))
            .unwrap_or(true)
    });
    let mut rca = rca_lines(&aggs, &rows, repo.as_deref(), target.as_deref())?;
    if aggs.is_empty() {
        rca.push("no CPU samples captured; use summary auto view for this template".to_string());
    }
    let rca_evidence = rca
        .iter()
        .filter_map(|line| evidence_from_line(line))
        .collect::<BTreeSet<_>>();
    if !rca_evidence.is_empty() {
        let not_in_rca = |line: &String| {
            evidence_from_line(line)
                .map(|evidence| !rca_evidence.contains(&evidence))
                .unwrap_or(true)
        };
        top.retain(not_in_rca);
        main.retain(not_in_rca);
    }
    let mut ev = Vec::new();
    for line in rca.iter().chain(top.iter()).chain(main.iter()) {
        if let Some(evidence) = evidence_from_line(line) {
            if !ev.contains(&evidence) {
                ev.push(evidence);
            }
        }
        if ev.len() >= 4 {
            break;
        }
    }
    let next = ev
        .first()
        .map(|evidence| {
            vec![format!(
                "aitrace drill {} {} --budget 900",
                shell_quote(&trace),
                evidence
            )]
        })
        .unwrap_or_else(|| {
            vec![format!(
                "aitrace summary {} --run {} --budget 1200",
                shell_quote(&trace),
                run
            )]
        });

    let mut output = DiagnoseOutput {
        kind: "aitrace.diagnose.v1",
        trace: trace.display().to_string(),
        run: resolved_run,
        target,
        rows: indexed_rows,
        mix,
        rca,
        top,
        main,
        swift,
        next,
    };
    trim_diagnose_to_budget(&mut output, budget, format);
    output::print(format, &output)
}

#[allow(clippy::too_many_arguments)]
pub fn find(
    trace: PathBuf,
    preset: Option<Preset>,
    symbol: Option<String>,
    module: Option<String>,
    thread: Option<String>,
    regex: Option<String>,
    budget: usize,
    limit: usize,
    no_auto_index: bool,
    format: OutputFormat,
) -> Result<()> {
    let search_preset = if symbol.is_some() && preset.is_none() {
        Some(Preset::Cpu)
    } else {
        preset
    };
    let (conn, _, _) = ensure_index_for(&trace, search_preset, no_auto_index, None)?;
    let mut terms_for_db = BTreeMap::new();
    if let Some(symbol) = &symbol {
        terms_for_db.insert("symbol", symbol.clone());
    }
    if let Some(module) = &module {
        terms_for_db.insert("module", module.clone());
    }
    if let Some(thread) = &thread {
        terms_for_db.insert("thread", thread.clone());
    }

    let mut rows = if symbol.is_some() {
        cache::load_rows_for_preset(
            &conn,
            search_preset.unwrap_or(Preset::Cpu),
            None,
            None,
            thread.as_deref(),
            false,
            250_000,
        )?
    } else if terms_for_db.is_empty() && regex.is_none() {
        cache::load_top_rows(
            &conn,
            search_preset.unwrap_or(Preset::Cpu),
            None,
            None,
            None,
            false,
            5000,
        )?
    } else {
        cache::search_rows(&conn, search_preset, &terms_for_db, 5000)?
    };

    if let Some(symbol) = &symbol {
        rows.retain(|row| symbol_query_matches(row, symbol));
    }
    if let Some(module) = &module {
        let module = module.to_ascii_lowercase();
        rows.retain(|row| {
            row.module_hint
                .as_deref()
                .unwrap_or("")
                .to_ascii_lowercase()
                .contains(&module)
                || row.flat_text.to_ascii_lowercase().contains(&module)
        });
    }

    if let Some(pattern) = &regex {
        let re = Regex::new(pattern).with_context(|| format!("invalid regex: {pattern}"))?;
        rows.retain(|row| re.is_match(&row.flat_text));
    }
    rows.truncate(limit);

    let query = [
        ("preset", preset.map(|p| p.as_str().to_string())),
        ("symbol", symbol),
        ("module", module),
        ("thread", thread),
        ("regex", regex),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|value| (key.to_string(), value)))
    .collect::<BTreeMap<_, _>>();

    let findings = findings_from_rows(
        search_preset.unwrap_or(Preset::Overview),
        &trace,
        rows,
        budget / limit.max(1).max(2),
    );
    let mut output = FindOutput {
        kind: "aitrace.find.v1",
        trace: trace.display().to_string(),
        query,
        next_commands: findings
            .iter()
            .take(1)
            .map(|f| {
                format!(
                    "aitrace drill {} {} --budget 1000",
                    shell_quote(&trace),
                    f.evidence
                )
            })
            .collect(),
        matches: findings,
    };
    trim_find_to_budget(&mut output, budget, format);
    output::print(format, &output)
}

pub fn drill(
    trace: PathBuf,
    id: String,
    preset: Preset,
    depth: usize,
    budget: usize,
    no_auto_index: bool,
    format: OutputFormat,
) -> Result<()> {
    let input_evidence = is_evidence_id_input(&id).then(|| normalize_evidence_input(&id));
    let effective_preset = input_evidence
        .as_deref()
        .and_then(preset_from_evidence)
        .unwrap_or(preset);
    let (conn, _, _) = ensure_index_for(&trace, Some(effective_preset), no_auto_index, None)?;
    let evidence = if let Some(evidence) = input_evidence {
        evidence
    } else {
        resolve_finding_id(&conn, preset, &trace, &id)?
    };

    let row = cache::row_by_evidence(&conn, &evidence)?;
    let (focus, nearby_evidence) = if let Some(row) = row {
        let run = evidence.split(':').nth(1);
        let target = (effective_preset == Preset::Memory)
            .then(|| cache::get_meta(&conn, "target_name").ok().flatten())
            .flatten();
        let aggregate_focus = findings_for_preset(
            &conn,
            &trace,
            effective_preset,
            run,
            target.as_deref(),
            None,
            true,
            100,
            budget / 2,
        )
        .ok()
        .and_then(|findings| {
            findings
                .into_iter()
                .find(|finding| finding.evidence == evidence)
        });
        let focus = aggregate_focus
            .unwrap_or_else(|| finding_from_row(effective_preset, &trace, &row, 1, budget / 2));
        let nearby = cache::neighboring_rows(&conn, &row, depth)?
            .into_iter()
            .map(|row| RowExcerpt {
                evidence: row.evidence_id,
                row_index: row.row_index,
                score: row.score,
                excerpt: output::truncate_chars(&row.flat_text, 220),
            })
            .collect();
        (Some(focus), nearby)
    } else {
        (None, Vec::new())
    };

    let hints = focus.as_ref().map(interpretation_hints).unwrap_or_else(|| {
        vec![
            "No indexed row matched; try a raw table evidence ID or rebuild with a broader preset"
                .to_string(),
        ]
    });

    let mut output = DrillOutput {
        kind: "aitrace.drill.v1",
        trace: trace.display().to_string(),
        id,
        resolved_evidence: evidence.clone(),
        focus,
        nearby_evidence,
        interpretation_hints: hints,
        next_commands: vec![format!(
            "aitrace raw {} {} --context {} --budget 4000",
            shell_quote(&trace),
            evidence,
            depth
        )],
    };
    trim_drill_to_budget(&mut output, budget, format);
    output::print(format, &output)
}

pub fn raw(
    trace: PathBuf,
    evidence: String,
    context: usize,
    budget: usize,
    no_auto_index: bool,
    format: OutputFormat,
) -> Result<()> {
    let evidence = normalize_evidence_input(&evidence);
    let preset = preset_from_evidence(&evidence);
    let (conn, _, _) = ensure_index_for(&trace, preset, no_auto_index, None)?;
    let mut raw = cache::raw_fragment(&conn, &evidence)?;
    if raw.is_none() {
        if let Some(row_index) = row_index_from_evidence(&evidence) {
            if let Some((table_evidence, _)) = evidence.rsplit_once(':') {
                if let Some(table_raw) = cache::raw_fragment(&conn, table_evidence)? {
                    if let Some(row_xml) = extract_xml_row(&table_raw.text, row_index) {
                        let text =
                            resolve_xml_row_refs(&table_raw.text, row_index).unwrap_or(row_xml);
                        raw = Some(cache::RawFragment {
                            evidence_id: evidence.clone(),
                            kind: "row".to_string(),
                            text,
                        });
                    }
                }
            }
        }
    }
    let row = cache::row_by_evidence(&conn, &evidence)?;
    let nearby = if context > 0 {
        if let Some(row) = row.as_ref() {
            cache::neighboring_rows(&conn, row, context)?
                .into_iter()
                .map(|row| RowExcerpt {
                    evidence: row.evidence_id,
                    row_index: row.row_index,
                    score: row.score,
                    excerpt: output::truncate_chars(&row.flat_text, 220),
                })
                .collect()
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    let text = if let Some(raw) = raw.as_ref() {
        output::truncate_chars(&raw.text, budget)
    } else if let Some(row) = row {
        output::truncate_chars(&row.flat_text, budget)
    } else {
        bail!("evidence not found in index: {evidence}");
    };

    let mut output = RawOutput {
        kind: "aitrace.raw.v1",
        trace: trace.display().to_string(),
        evidence,
        raw_kind: raw.map(|raw| raw.kind),
        text,
        nearby,
    };
    trim_raw_to_budget(&mut output, budget, format);
    output::print(format, &output)
}

fn prof_enabled() -> bool {
    std::env::var_os("AITRACE_PROFILE").is_some()
}

fn prof_elapsed(label: &str, start: std::time::Instant) {
    if prof_enabled() {
        eprintln!("[prof] {label}: {:?}", start.elapsed());
    }
}

#[allow(clippy::too_many_arguments)]
fn build_index(
    trace: &Path,
    conn: &Connection,
    preset: Option<Preset>,
    run_filter: Option<&str>,
    toc_override: Option<toc::Toc>,
    cache_info: &cache::CacheInfo,
    limit_rows_per_table: usize,
    force: bool,
) -> Result<IndexOutput> {
    let selected = selected_presets(preset);
    if force {
        cache::clear_index(conn)?;
    }

    let t_start = std::time::Instant::now();
    let t0 = std::time::Instant::now();
    let toc = if let Some(toc) = toc_override {
        toc
    } else {
        let toc_xml = xctrace::export_toc(trace)?;
        toc::parse_toc(&toc_xml)?
    };
    prof_elapsed("toc", t0);
    let resolved_run = resolve_run_filter(&toc, run_filter)?;
    let target_run = resolved_run
        .as_deref()
        .and_then(|number| toc.runs.iter().find(|run| run.number == number))
        .or_else(|| toc.runs.last());
    let target_name = target_run.and_then(|run| run.target_name.clone());
    let target_pid = target_run.and_then(|run| run.target_pid.clone());
    with_transaction(conn, |conn| {
        cache::set_meta(conn, "parser_version", cache::PARSER_VERSION)?;
        cache::set_meta(conn, "trace_fingerprint", &cache_info.trace_fingerprint)?;
        cache::set_meta(conn, "complete", "false")?;
        cache::clear_truncation_meta_for_presets(
            conn,
            &selected.iter().map(|p| p.as_str()).collect::<Vec<_>>(),
        )?;
        if let Some(target_name) = target_name.as_deref() {
            cache::set_meta(conn, "target_name", target_name)?;
        }
        if let Some(target_pid) = target_pid.as_deref() {
            cache::set_meta(conn, "target_pid", target_pid)?;
        }
        for schema in &toc.schemas {
            cache::insert_schema(conn, schema)?;
        }
        Ok(())
    })?;

    let mut warnings = Vec::new();
    let mut exported_tables = Vec::new();
    let mut tasks = Vec::new();
    let mut unique_schemas = BTreeMap::<String, SchemaRef>::new();

    for selected_preset in selected.iter().copied() {
        let matched = matching_schemas(&toc.schemas, selected_preset);
        let matched = matched
            .into_iter()
            .filter(|schema| {
                resolved_run
                    .as_ref()
                    .map(|run| schema.run == *run)
                    .unwrap_or(true)
            })
            .collect::<Vec<_>>();
        if matched.is_empty() {
            warnings.push(format!(
                "no table matched preset '{}'",
                selected_preset.as_str()
            ));
            continue;
        }

        for schema in matched {
            unique_schemas
                .entry(schema.suggested_xpath.clone())
                .or_insert_with(|| schema.clone());
            tasks.push(IndexTask {
                preset: selected_preset,
                schema: schema.clone(),
            });
        }
    }

    let t1 = std::time::Instant::now();
    let exported = export_schemas_parallel(
        trace,
        unique_schemas.into_values().collect(),
        limit_rows_per_table,
    );
    prof_elapsed("export_parallel", t1);
    let mut export_cache = HashMap::<String, (Vec<u8>, Vec<ParsedRow>, bool)>::new();
    for (schema, result) in exported {
        match result {
            Ok((xml, rows, capped)) => {
                export_cache.insert(schema.suggested_xpath, (xml, rows, capped));
            }
            Err(err) => warnings.push(format!(
                "failed to export {} table {} ({}): {}",
                schema.run, schema.table_index, schema.schema_name, err
            )),
        }
    }

    let t2 = std::time::Instant::now();
    let mut incomplete_presets = Vec::<Preset>::new();
    for task in tasks {
        let Some((xml, rows, capped)) = export_cache.get(&task.schema.suggested_xpath) else {
            if !incomplete_presets.contains(&task.preset) {
                incomplete_presets.push(task.preset);
            }
            continue;
        };
        let table_evidence = table_evidence_id(task.preset, &task.schema);
        let mut rows_indexed = 0usize;
        with_transaction(conn, |conn| {
            if xml.len() <= RAW_TABLE_STORE_LIMIT_BYTES {
                cache::insert_raw_fragment(
                    conn,
                    &table_evidence,
                    "table",
                    Some(task.preset),
                    &task.schema,
                    None,
                    xml,
                )?;
            } else {
                warnings.push(format!(
                    "raw table omitted for {} run {} table {} ({} bytes > {} bytes); indexed row evidence remains available",
                    task.schema.schema_name,
                    task.schema.run,
                    task.schema.table_index,
                    xml.len(),
                    RAW_TABLE_STORE_LIMIT_BYTES
                ));
            }

            let indexed_rows = rows
                .iter()
                .map(|row| {
                    let evidence_id = row_evidence_id(task.preset, &task.schema, row.row_index);
                    indexed_row_from_parsed(
                        task.preset,
                        &task.schema,
                        row.row_index,
                        evidence_id,
                        row.flat_text.clone(),
                    )
                })
                .collect::<Vec<_>>();
            rows_indexed = indexed_rows.len();
            cache::insert_rows(conn, &indexed_rows)?;
            if *capped {
                cache::set_meta(
                    conn,
                    &format!(
                        "truncated:{}:{}:{}",
                        task.preset.as_str(),
                        task.schema.run,
                        task.schema.table_index
                    ),
                    "true",
                )?;
            }
            Ok(())
        })?;
        exported_tables.push(ExportedTable {
            preset: task.preset.as_str().to_string(),
            run: task.schema.run.clone(),
            table_index: task.schema.table_index,
            schema_name: task.schema.schema_name.clone(),
            evidence: table_evidence,
            rows_indexed,
            bytes: xml.len(),
        });
    }

    let indexed_run_marker = resolved_run
        .clone()
        .or_else(|| toc.runs.last().map(|run| run.number.clone()));
    with_transaction(conn, |conn| {
        cache::set_meta(
            conn,
            "complete",
            if incomplete_presets.is_empty() {
                "true"
            } else {
                "false"
            },
        )?;
        for preset in selected
            .iter()
            .copied()
            .filter(|preset| !incomplete_presets.contains(preset))
        {
            cache::set_meta(conn, &format!("indexed:{}:any", preset.as_str()), "true")?;
            if let Some(run) = indexed_run_marker.as_deref() {
                cache::set_meta(
                    conn,
                    &format!("indexed:{}:run:{}", preset.as_str(), run),
                    "true",
                )?;
                cache::set_meta(
                    conn,
                    &format!("latest_indexed_run:{}", preset.as_str()),
                    run,
                )?;
                cache::set_meta(conn, "latest_indexed_run:any", run)?;
            }
        }
        Ok(())
    })?;
    prof_elapsed("insert_rows_total", t2);
    prof_elapsed("build_index_total", t_start);
    let indexed_rows = cache::row_count(conn, None)?;
    Ok(IndexOutput {
        kind: "aitrace.index.v1",
        trace: trace.display().to_string(),
        cache: cache_info.clone(),
        selected_presets: selected.iter().map(|p| p.as_str().to_string()).collect(),
        exported_tables,
        indexed_rows,
        warnings,
        next_commands: default_next_commands(trace),
    })
}

fn export_schemas_parallel(
    trace: &Path,
    schemas: Vec<SchemaRef>,
    limit_rows_per_table: usize,
) -> Vec<SchemaExportResult> {
    let jobs = export_jobs().max(1).min(schemas.len().max(1));
    let queue = Arc::new(Mutex::new(VecDeque::from(schemas)));

    let handles = (0..jobs)
        .map(|_| {
            let trace = trace.to_path_buf();
            let queue = Arc::clone(&queue);
            thread::spawn(move || {
                let mut out = Vec::new();
                loop {
                    let schema = queue.lock().ok().and_then(|mut queue| queue.pop_front());
                    let Some(schema) = schema else {
                        break;
                    };
                    let te = std::time::Instant::now();
                    let result =
                        xctrace::export_xpath(&trace, &schema.suggested_xpath).and_then(|xml| {
                            prof_elapsed("xctrace_export_one", te);
                            let tp = std::time::Instant::now();
                            let row_limit = row_limit_for_schema(&schema, limit_rows_per_table);
                            let rows = parse_rows(&xml, row_limit)?;
                            prof_elapsed("parse_rows_one", tp);
                            let capped = export_xml_capped(&xml)
                                || (rows.len() >= row_limit && count_row_tags(&xml) > rows.len());
                            Ok((xml, rows, capped))
                        });
                    out.push((schema, result));
                }
                out
            })
        })
        .collect::<Vec<_>>();

    let mut out = Vec::new();
    for handle in handles {
        if let Ok(mut results) = handle.join() {
            out.append(&mut results);
        }
    }
    out.sort_by(|(left, _), (right, _)| {
        left.run
            .cmp(&right.run)
            .then(left.table_index.cmp(&right.table_index))
    });
    out
}

fn export_xml_capped(xml: &[u8]) -> bool {
    let mut end = xml.len();
    while end > 0 && xml[end - 1].is_ascii_whitespace() {
        end -= 1;
    }
    !xml[..end].ends_with(b"</trace-query-result>")
}

fn count_row_tags(xml: &[u8]) -> usize {
    memchr::memmem::find_iter(xml, b"<row").count()
}

fn row_limit_for_schema(schema: &SchemaRef, configured: usize) -> usize {
    let name = schema.schema_name.to_ascii_lowercase();
    if matches!(
        name.as_str(),
        "time-profile" | "cpu-profile" | "time-sample"
    ) {
        configured.max(100_000)
    } else if name == "kdebug" || name.contains("signpost") {
        configured.min(5_000)
    } else {
        configured
    }
}

fn export_jobs() -> usize {
    std::env::var("AITRACE_JOBS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|jobs| *jobs > 0)
        .unwrap_or_else(|| {
            thread::available_parallelism()
                .map(|n| n.get().clamp(1, 8))
                .unwrap_or(2)
        })
}

fn with_transaction<T>(conn: &Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    conn.execute_batch("BEGIN IMMEDIATE")?;
    match f(conn) {
        Ok(value) => {
            conn.execute_batch("COMMIT")?;
            Ok(value)
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK");
            Err(err)
        }
    }
}

fn ensure_index_for(
    trace: &Path,
    preset: Option<Preset>,
    no_auto_index: bool,
    run_filter: Option<&str>,
) -> Result<(Connection, cache::CacheInfo, Option<String>)> {
    validate_trace(trace)?;
    let cache_info = cache::db_path_for(trace, "")?;
    let db_path = PathBuf::from(&cache_info.db_path);
    let conn = cache::open_db(&db_path)?;
    let mut toc_for_build = None;
    let resolved_run = if matches!(run_filter, Some("latest")) {
        if let Some(run) = cache::latest_indexed_run(&conn, preset)? {
            Some(run)
        } else if no_auto_index {
            Some("latest".to_string())
        } else {
            let toc_xml = xctrace::export_toc(trace)?;
            let toc = toc::parse_toc(&toc_xml)?;
            let resolved = resolve_run_filter(&toc, run_filter)?;
            toc_for_build = Some(toc);
            resolved
        }
    } else {
        run_filter
            .filter(|run| !run.eq_ignore_ascii_case("all"))
            .map(ToString::to_string)
    };
    let needs_index = match preset {
        Some(preset) => {
            if let Some(run) = resolved_run.as_deref() {
                !cache::indexed_preset_run_exists(&conn, preset, run)?
            } else {
                !cache::indexed_preset_exists(&conn, preset)?
            }
        }
        None => cache::row_count(&conn, None)? == 0,
    };
    if needs_index {
        if no_auto_index {
            bail!(
                "index is missing for {}; run: aitrace index {}",
                preset.map(|p| p.as_str()).unwrap_or("all presets"),
                shell_quote(trace)
            );
        }
        let _ = build_index(
            trace,
            &conn,
            preset,
            resolved_run.as_deref(),
            toc_for_build,
            &cache_info,
            10_000,
            false,
        )?;
    }
    Ok((conn, cache_info, resolved_run))
}

fn resolve_run_filter(toc: &toc::Toc, run_filter: Option<&str>) -> Result<Option<String>> {
    match run_filter {
        None => Ok(None),
        Some(run) if run.eq_ignore_ascii_case("all") => Ok(None),
        Some(run) if run.eq_ignore_ascii_case("latest") => toc
            .runs
            .last()
            .map(|run| Some(run.number.clone()))
            .context("trace has no runs"),
        Some(run) => Ok(Some(run.to_string())),
    }
}

fn selected_presets(preset: Option<Preset>) -> Vec<Preset> {
    match preset {
        Some(Preset::Overview) | None => Preset::all_index_presets().to_vec(),
        Some(preset) => vec![preset],
    }
}

fn merge_schema_refs<'a>(
    primary: Vec<&'a SchemaRef>,
    fallback: Vec<&'a SchemaRef>,
) -> Vec<&'a SchemaRef> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for schema in primary.into_iter().chain(fallback) {
        if seen.insert((
            schema.run.clone(),
            schema.table_index,
            schema.schema_name.clone(),
        )) {
            out.push(schema);
        }
    }
    out
}

fn matching_schemas(schemas: &[SchemaRef], preset: Preset) -> Vec<&SchemaRef> {
    if preset == Preset::Animation {
        let primary = schemas
            .iter()
            .filter(|schema| is_primary_animation_schema(&schema.schema_name))
            .collect::<Vec<_>>();
        let fallback = schemas
            .iter()
            .filter(|schema| {
                is_animation_schema(&schema.schema_name, schema.name.as_deref())
                    && !is_low_value_animation_schema(&schema.schema_name)
            })
            .collect::<Vec<_>>();
        let merged = merge_schema_refs(primary, fallback);
        if !merged.is_empty() {
            return merged;
        }
    }

    if preset == Preset::Cpu {
        let primary = schemas
            .iter()
            .filter(|schema| {
                let name = schema.schema_name.to_ascii_lowercase();
                name == "cpu-profile" || name == "time-profile"
            })
            .collect::<Vec<_>>();
        if !primary.is_empty() {
            return primary;
        }

        let time_samples = schemas
            .iter()
            .filter(|schema| schema.schema_name.eq_ignore_ascii_case("time-sample"))
            .collect::<Vec<_>>();
        if !time_samples.is_empty() {
            return time_samples;
        }
    }

    if preset == Preset::Memory {
        let primary = schemas
            .iter()
            .filter(|schema| is_memory_schema(&schema.schema_name))
            .collect::<Vec<_>>();
        if !primary.is_empty() {
            return primary;
        }
    }

    if preset == Preset::Health {
        let primary = schemas
            .iter()
            .filter(|schema| is_primary_health_schema(&schema.schema_name))
            .collect::<Vec<_>>();
        if !primary.is_empty() {
            return primary;
        }
        let fallback = schemas
            .iter()
            .filter(|schema| is_health_schema(&schema.schema_name, schema.name.as_deref()))
            .collect::<Vec<_>>();
        if !fallback.is_empty() {
            return fallback;
        }
    }

    if preset == Preset::Ui {
        let primary = schemas
            .iter()
            .filter(|schema| is_primary_ui_schema(&schema.schema_name))
            .collect::<Vec<_>>();
        let fallback = schemas
            .iter()
            .filter(|schema| {
                is_ui_schema(&schema.schema_name, schema.name.as_deref())
                    && !is_low_value_animation_schema(&schema.schema_name)
            })
            .collect::<Vec<_>>();
        let merged = merge_schema_refs(primary, fallback);
        if !merged.is_empty() {
            return merged;
        }
    }

    let mut domain_primary = match preset {
        Preset::Diagnostics => schemas
            .iter()
            .filter(|schema| is_primary_diagnostics_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Energy => schemas
            .iter()
            .filter(|schema| is_primary_energy_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::File => schemas
            .iter()
            .filter(|schema| is_primary_file_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Network => schemas
            .iter()
            .filter(|schema| is_primary_network_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Oslog => schemas
            .iter()
            .filter(|schema| is_primary_oslog_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Poi => schemas
            .iter()
            .filter(|schema| is_primary_poi_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Gpu => schemas
            .iter()
            .filter(|schema| is_primary_gpu_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Audio => schemas
            .iter()
            .filter(|schema| is_primary_audio_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Concurrency => schemas
            .iter()
            .filter(|schema| is_primary_concurrency_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Data => schemas
            .iter()
            .filter(|schema| is_primary_data_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        Preset::Ai => schemas
            .iter()
            .filter(|schema| is_primary_ai_schema(&schema.schema_name))
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    if preset == Preset::File
        && domain_primary
            .iter()
            .any(|schema| schema.schema_name.eq_ignore_ascii_case("fssyscall"))
    {
        domain_primary.retain(|schema| {
            !schema
                .schema_name
                .eq_ignore_ascii_case("filedescriptortimeslices")
                && !schema
                    .schema_name
                    .eq_ignore_ascii_case("diskiolatencyaverages")
        });
    }
    if preset == Preset::Energy
        && domain_primary.iter().any(|schema| {
            schema
                .schema_name
                .eq_ignore_ascii_case("activity-monitor-process-live")
        })
    {
        domain_primary.retain(|schema| {
            !schema
                .schema_name
                .eq_ignore_ascii_case("activity-monitor-process-ledger")
        });
    }
    if preset == Preset::Concurrency
        && domain_primary.iter().any(|schema| {
            schema
                .schema_name
                .eq_ignore_ascii_case("SwiftTaskStateTable")
        })
    {
        domain_primary.retain(|schema| {
            !schema
                .schema_name
                .eq_ignore_ascii_case("SwiftTaskCollectionlessStateTable")
        });
    }
    if preset == Preset::Gpu {
        let overview_core = domain_primary
            .iter()
            .filter(|schema| {
                matches!(
                    schema.schema_name.to_ascii_lowercase().as_str(),
                    "metal-perf-overview-layer-duration-metric"
                        | "metal-perf-overview-layer-count-metric"
                )
            })
            .copied()
            .collect::<Vec<_>>();
        if !overview_core.is_empty() {
            return overview_core;
        }
        let has_driver_intervals = domain_primary.iter().any(|schema| {
            schema
                .schema_name
                .eq_ignore_ascii_case("metal-driver-intervals")
        });
        if has_driver_intervals {
            domain_primary.retain(|schema| {
                matches!(
                    schema.schema_name.to_ascii_lowercase().as_str(),
                    "metal-driver-intervals"
                        | "metal-gpu-execution-points"
                        | "graphics-compiler-activity-intervals"
                        | "graphics-compiler-spill-events"
                )
            });
        } else {
            let has_app_intervals = domain_primary.iter().any(|schema| {
                schema
                    .schema_name
                    .eq_ignore_ascii_case("metal-application-intervals")
            });
            if has_app_intervals {
                domain_primary.retain(|schema| {
                    matches!(
                        schema.schema_name.to_ascii_lowercase().as_str(),
                        "metal-application-intervals"
                            | "metal-gpu-execution-points"
                            | "graphics-compiler-activity-intervals"
                            | "graphics-compiler-spill-events"
                    )
                });
            }
        }
    }
    if !domain_primary.is_empty() {
        return domain_primary;
    }

    schemas
        .iter()
        .filter(|schema| {
            toc::schema_matches(
                &schema.schema_name,
                schema.name.as_deref(),
                preset.schema_needles(),
            )
        })
        .collect()
}

fn is_primary_diagnostics_schema(schema_name: &str) -> bool {
    matches!(
        schema_name.to_ascii_lowercase().as_str(),
        "hang-risks" | "potential-hangs" | "device-thermal-state-intervals"
    )
}

fn is_primary_oslog_schema(schema_name: &str) -> bool {
    schema_name.eq_ignore_ascii_case("os-log")
}

fn is_primary_poi_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    name == "ossignpostintervals" || name == "pointsofinterestevents"
}

fn is_primary_energy_schema(schema_name: &str) -> bool {
    matches!(
        schema_name.to_ascii_lowercase().as_str(),
        "activity-monitor-process-live" | "activity-monitor-process-ledger"
    )
}

fn is_primary_file_schema(schema_name: &str) -> bool {
    matches!(
        schema_name.to_ascii_lowercase().as_str(),
        "fssyscall"
            | "diskioroutines"
            | "diskiolatencyaverages"
            | "detectedfsantipatterns"
            | "filedescriptortimeslices"
    )
}

fn is_primary_network_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    name.starts_with("network-connection")
        || name == "networkconnectionstats"
        || (name.starts_with("com-apple-cfnetwork-") && !name.ends_with("-drawables"))
}

fn is_primary_gpu_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    name.contains("metal-perf-overview-")
        || name.contains("command-buffer-completed")
        || name.contains("command-buffer-submissions")
        || name.contains("gpu-intervals")
        || name.contains("gpu-state-intervals")
        || name.contains("gpu-execution-points")
        || (name.contains("shader-profiler") && !name.contains("shader-list"))
        || name.contains("gpu-counter")
        || name.contains("driver-event")
        || name.contains("resource-allocations")
        || name.contains("current-allocated-size")
        || name.contains("application-intervals")
        || name.contains("driver-intervals")
        || name.starts_with("ane-hw")
        || name.starts_with("mps-hw")
        || name.starts_with("metal-perf-overview")
        || name == "odieprofile"
}

fn is_primary_audio_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    name.starts_with("audio-hal-io-cycle")
        || name.starts_with("audio-hal-client-io-cycle")
        || name.starts_with("audio-hal-zero-timestamp")
}

fn is_primary_concurrency_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    (name.starts_with("swifttask")
        || name.starts_with("swiftactor")
        || name.starts_with("swiftconcurrecy")
        || name.starts_with("swiftconcurrency"))
        && !name.contains("count")
        && !name.contains("queuesize")
        && !name.contains("lifetime")
}

fn is_primary_data_schema(schema_name: &str) -> bool {
    schema_name.to_ascii_lowercase().starts_with("core-data-")
}

fn is_primary_ai_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "modelloadingtable"
            | "modelinferencetable"
            | "sessiontable"
            | "tooltable"
            | "fmeventtable"
            | "requesttable"
            | "instructionstable"
            | "odieprofile"
    ) || name.starts_with("ane-hw")
        || name.starts_with("mps-hw")
}

fn is_animation_schema(schema_name: &str, name: Option<&str>) -> bool {
    let haystack = format!(
        "{} {}",
        schema_name.to_ascii_lowercase(),
        name.unwrap_or("").to_ascii_lowercase()
    );
    contains_any(
        &haystack,
        &[
            "animation",
            "core-animation",
            "core animation",
            "ca-",
            "display-compositor",
            "display-link",
            "display-surface",
            "display-vsync",
            "displayed-surfaces",
            "cadisplaylink",
            "hitch",
            "jank",
            "frame",
            "fps",
            "compositor",
            "visual-chain",
            "visual-connection",
            "render-server",
            "render server",
            "swiftui-update",
            "swiftui-causes",
        ],
    )
}

fn is_primary_animation_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "hitches" | "hitches-updates" | "potential-hangs" | "hang-risks"
    )
}

fn is_primary_ui_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "hitches"
            | "hitches-updates"
            | "swiftui-update"
            | "swiftui-updates"
            | "swiftui-causes"
            | "swiftui-full-causes"
            | "swiftui-layout-updates"
            | "potential-hangs"
            | "hang-risks"
    )
}

fn is_low_value_animation_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    !is_primary_animation_schema(&name)
        && (name.starts_with("hitches-")
            || contains_any(
                &name,
                &[
                    "device-gpu-info",
                    "device-display-info",
                    "display-compositor-events-interval",
                    "display-compositor-interval",
                    "display-events-interval",
                    "display-surface-queue",
                    "display-surface-swap",
                    "display-vsyncs-interval",
                    "displayed-surfaces-interval",
                    "metal-",
                    "metal-gpu-info",
                    "metal-command-buffer-completed",
                    "metal-io-surface-access",
                    "metal-object-dependency",
                    "metal-visual-highlight",
                    "known-compositor-process",
                    "process-info",
                    "thread-info",
                    "time-info",
                ],
            ))
}

fn is_health_schema(schema_name: &str, name: Option<&str>) -> bool {
    let haystack = format!(
        "{} {}",
        schema_name.to_ascii_lowercase(),
        name.unwrap_or("").to_ascii_lowercase()
    );
    contains_any(
        &haystack,
        &[
            "health",
            "hang-risk",
            "hang-risks",
            "potential-hang",
            "issue",
            "diagnostic",
            "fault",
            "thermal",
            "pressure",
            "watchdog",
        ],
    )
}

fn is_primary_health_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "hang-risks" | "device-thermal-state" | "device-thermal-state-intervals"
    )
}

fn is_ui_schema(schema_name: &str, name: Option<&str>) -> bool {
    let haystack = format!(
        "{} {}",
        schema_name.to_ascii_lowercase(),
        name.unwrap_or("").to_ascii_lowercase()
    );
    contains_any(
        &haystack,
        &[
            "swiftui",
            "ui.",
            "uikit",
            "appkit",
            "layout",
            "display-compositor",
            "display-surface",
            "hitch",
            "visual-chain",
            "visual-connection",
        ],
    ) || (haystack.contains("view") && !haystack.contains("overview"))
}

fn is_memory_schema(schema_name: &str) -> bool {
    let name = schema_name.to_ascii_lowercase();
    matches!(
        name.as_str(),
        "allocations.statistics"
            | "allocations.allocations-list"
            | "leaks.leaks"
            | "vm-tracker.regions-map"
            | "virtual-memory"
            | "vm-tracker"
            | "vmtrack"
    ) || (name.contains("allocation") && name.contains("statistics"))
        || name.contains("vm-tracker")
        || name.contains("virtual-memory")
}

fn available_views(schemas: &[SchemaRef]) -> Vec<String> {
    let mut views = Vec::new();
    for preset in Preset::all_index_presets() {
        if !matching_schemas(schemas, *preset).is_empty() {
            views.push(preset.as_str().to_string());
        }
    }
    views
}

fn primary_preset_for_template(template: &str) -> Option<Preset> {
    Some(match template {
        "Activity Monitor" => Preset::Energy,
        "Allocations" | "Game Memory" | "Leaks" => Preset::Memory,
        "Animation Hitches" => Preset::Animation,
        "SwiftUI" => Preset::Ui,
        "App Launch" => Preset::Launch,
        "Audio System Trace" => Preset::Audio,
        "CPU Counters" => Preset::CpuCounters,
        "CPU Profiler" | "Processor Trace" | "System Trace" | "Time Profiler" => Preset::Cpu,
        "Core AI" | "Foundation Models" => Preset::Ai,
        "Data Persistence" => Preset::Data,
        "File Activity" => Preset::File,
        "Game Performance"
        | "Game Performance Overview"
        | "Metal System Trace"
        | "RealityKit Trace" => Preset::Gpu,
        "Logging" => Preset::Oslog,
        "Network" => Preset::Network,
        "Power Profiler" => Preset::Power,
        "Swift Concurrency" => Preset::Concurrency,
        _ => return None,
    })
}

fn auto_preset_for_trace(trace: &Path) -> Result<Preset> {
    if let Some(preset) = detect_template_name(trace)
        .as_deref()
        .and_then(primary_preset_for_template)
    {
        return Ok(preset);
    }
    let toc_xml = xctrace::export_toc(trace)?;
    let toc = toc::parse_toc(&toc_xml)?;
    let template = toc
        .template_name
        .clone()
        .or_else(|| detect_template_name(trace));
    let views = prioritize_views_for_trace(available_views(&toc.schemas), template.as_deref());
    Ok(views
        .first()
        .and_then(|view| preset_from_long_name(view))
        .filter(|preset| *preset != Preset::Overview)
        .unwrap_or(Preset::Cpu))
}

fn prioritize_views_for_trace(mut views: Vec<String>, template: Option<&str>) -> Vec<String> {
    let priority = match template {
        Some("Activity Monitor") => &["energy", "health", "memory", "cpu", "diagnostics"][..],
        Some("Allocations") | Some("Game Memory") | Some("Leaks") => {
            &["memory", "cpu", "diagnostics", "thread-state"][..]
        }
        Some("Animation Hitches") => &["animation", "ui", "gpu", "cpu", "thread-state"][..],
        Some("SwiftUI") => &["ui", "animation", "cpu", "thread-state", "diagnostics"][..],
        Some("App Launch") => &["launch", "file", "cpu", "thread-state", "diagnostics"][..],
        Some("Audio System Trace") => &["audio", "cpu", "thread-state", "diagnostics", "oslog"][..],
        Some("CPU Counters") | Some("CPU Profiler") => {
            &["cpu-counters", "cpu", "diagnostics", "thread-state"][..]
        }
        Some("Core AI") | Some("Foundation Models") => {
            &["ai", "gpu", "cpu", "oslog", "diagnostics"][..]
        }
        Some("Data Persistence") => &["data", "file", "oslog", "diagnostics"][..],
        Some("File Activity") => &["file", "diagnostics", "thread-state", "cpu"][..],
        Some("Game Performance")
        | Some("Game Performance Overview")
        | Some("Metal System Trace")
        | Some("RealityKit Trace") => &["gpu", "cpu", "memory", "thread-state", "power"][..],
        Some("Logging") => &["oslog", "poi", "diagnostics"][..],
        Some("Network") => &["network", "file", "diagnostics", "thread-state"][..],
        Some("Power Profiler") => &["power", "energy", "health", "cpu"][..],
        Some("Processor Trace") | Some("System Trace") => &[
            "cpu",
            "thread-state",
            "diagnostics",
            "file",
            "memory",
            "power",
            "oslog",
        ][..],
        Some("Swift Concurrency") => &["concurrency", "thread-state", "cpu", "diagnostics"][..],
        Some("Time Profiler") => &["cpu", "thread-state", "diagnostics", "memory"][..],
        _ => &[][..],
    };

    let mut ordered = Vec::new();
    for wanted in priority {
        if let Some(pos) = views.iter().position(|view| view == wanted) {
            ordered.push(views.remove(pos));
        }
    }
    ordered.extend(views);
    ordered
}

fn template_resource_name(bytes: &[u8]) -> Option<&'static str> {
    let marker = b"rsrc://template";
    let start = bytes
        .windows(marker.len())
        .position(|window| window == marker)?
        + marker.len();
    let end = bytes[start..]
        .iter()
        .position(|byte| !byte.is_ascii_alphanumeric())
        .map(|pos| start + pos)
        .unwrap_or(bytes.len());
    match bytes.get(start..end)? {
        b"ActivityMonitor" => Some("Activity Monitor"),
        b"Hitches" => Some("Animation Hitches"),
        b"AppLaunch" => Some("App Launch"),
        b"Game" => {
            if contains_bytes(bytes, b"Measures game memory use") {
                Some("Game Memory")
            } else if contains_bytes(bytes, b"low-overhead performance metrics") {
                Some("Game Performance Overview")
            } else {
                Some("Game Performance")
            }
        }
        b"CoreAudio" => Some("Audio System Trace"),
        b"CoreAI" => Some("Core AI"),
        b"CPUBottlenecks" => Some("CPU Counters"),
        b"CPUProfiler" => Some("CPU Profiler"),
        b"CoreData" => Some("Data Persistence"),
        b"FileActivity" => Some("File Activity"),
        b"FoundationModels" => Some("Foundation Models"),
        b"Logging" => Some("Logging"),
        b"MetalSystemTrace" => Some("Metal System Trace"),
        b"Network" => Some("Network"),
        b"PowerProfiler" => Some("Power Profiler"),
        b"ProcessorTrace" => Some("Processor Trace"),
        b"SwiftConcurrency" => Some("Swift Concurrency"),
        b"SwiftUI" => Some("SwiftUI"),
        _ => None,
    }
}

fn detect_template_name(trace: &Path) -> Option<String> {
    const TEMPLATES: &[&str] = &[
        "Game Performance Overview",
        "Foundation Models",
        "Swift Concurrency",
        "Animation Hitches",
        "Activity Monitor",
        "Metal System Trace",
        "Audio System Trace",
        "Data Persistence",
        "Game Performance",
        "Power Profiler",
        "Processor Trace",
        "RealityKit Trace",
        "System Trace",
        "Time Profiler",
        "Game Memory",
        "App Launch",
        "CPU Counters",
        "CPU Profiler",
        "File Activity",
        "Core AI",
        "Network",
        "Logging",
        "Leaks",
        "Allocations",
        "SwiftUI",
    ];
    let bytes = fs::read(trace.join("form.template")).ok()?;
    if let Some(template) = template_resource_name(&bytes) {
        return Some(template.to_string());
    }
    if contains_bytes(&bytes, b"XRLeak") {
        return Some("Leaks".to_string());
    }
    if contains_bytes(&bytes, b"RealityKit") {
        return Some("RealityKit Trace".to_string());
    }
    if contains_bytes(&bytes, b"System Trace") {
        return Some("System Trace".to_string());
    }
    if contains_bytes(&bytes, b"Allocations List") {
        return Some("Allocations".to_string());
    }
    TEMPLATES
        .iter()
        .find(|template| contains_bytes(&bytes, template.as_bytes()))
        .map(|template| (*template).to_string())
}

fn contains_bytes(bytes: &[u8], needle: &[u8]) -> bool {
    memchr::memmem::find(bytes, needle).is_some()
}

#[derive(Debug, Clone)]
struct XmlNode {
    name: String,
    attrs: Vec<(String, String)>,
    text: String,
    children: Vec<XmlNode>,
}

impl XmlNode {
    fn new(e: &BytesStart<'_>) -> Self {
        Self {
            name: String::from_utf8_lossy(e.name().as_ref()).into_owned(),
            attrs: e
                .attributes()
                .with_checks(false)
                .flatten()
                .map(|attr| {
                    (
                        String::from_utf8_lossy(attr.key.as_ref()).into_owned(),
                        attr.unescape_value()
                            .map(|value| value.into_owned())
                            .unwrap_or_else(|_| {
                                String::from_utf8_lossy(attr.value.as_ref()).into_owned()
                            }),
                    )
                })
                .collect(),
            text: String::new(),
            children: Vec::new(),
        }
    }

    fn attr(&self, key: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|(attr, _)| attr == key)
            .map(|(_, value)| value.as_str())
    }

    fn push_text(&mut self, text: &str) {
        self.text.push_str(text);
    }
}

fn parse_rows(xml: &[u8], limit: usize) -> Result<Vec<ParsedRow>> {
    let columns = parse_schema_columns(xml)?;
    let mut reader = Reader::from_reader(Cursor::new(xml));
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut rows = Vec::new();
    let mut refs = HashMap::<String, String>::new();
    let mut stack = Vec::<XmlNode>::new();
    let mut row_index = 0usize;

    loop {
        match reader.read_event_into(&mut buf)? {
            Event::Start(e) => {
                if !stack.is_empty() || e.name().as_ref() == b"row" {
                    stack.push(XmlNode::new(&e));
                }
            }
            Event::Empty(e) => {
                if !stack.is_empty() || e.name().as_ref() == b"row" {
                    let node = XmlNode::new(&e);
                    if finish_xml_node(
                        node,
                        &mut stack,
                        &mut refs,
                        &mut rows,
                        &mut row_index,
                        &columns,
                    ) && rows.len() >= limit
                    {
                        break;
                    }
                }
            }
            Event::Text(e) => {
                if let Some(node) = stack.last_mut() {
                    let raw = String::from_utf8_lossy(e.as_ref());
                    let text = quick_xml::escape::unescape(&raw)
                        .map(|text| text.into_owned())
                        .unwrap_or_else(|_| raw.into_owned());
                    node.push_text(text.trim());
                }
            }
            Event::GeneralRef(e) => {
                if let Some(node) = stack.last_mut() {
                    node.push_text(&resolve_xml_ref(&e));
                }
            }
            Event::CData(e) => {
                if let Some(node) = stack.last_mut() {
                    node.push_text(String::from_utf8_lossy(e.as_ref()).trim());
                }
            }
            Event::End(_) => {
                if let Some(node) = stack.pop() {
                    if finish_xml_node(
                        node,
                        &mut stack,
                        &mut refs,
                        &mut rows,
                        &mut row_index,
                        &columns,
                    ) && rows.len() >= limit
                    {
                        break;
                    }
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }

    Ok(rows)
}

fn finish_xml_node(
    node: XmlNode,
    stack: &mut [XmlNode],
    refs: &mut HashMap<String, String>,
    rows: &mut Vec<ParsedRow>,
    row_index: &mut usize,
    columns: &[String],
) -> bool {
    if node.name == "row" && stack.is_empty() {
        *row_index += 1;
        rows.push(ParsedRow {
            row_index: *row_index,
            flat_text: flatten_xml_row(&node, refs, columns),
        });
        return true;
    }

    if let Some(id) = node.attr("id") {
        refs.insert(id.to_string(), canonical_xml_node(&node, refs));
    }
    if let Some(parent) = stack.last_mut() {
        parent.children.push(node);
    }
    false
}

fn flatten_xml_row(row: &XmlNode, refs: &HashMap<String, String>, columns: &[String]) -> String {
    let mut parts = xml_attr_parts(row, &["id", "ref"]);
    for (index, child) in row.children.iter().enumerate() {
        let value = canonical_xml_node(child, refs);
        let value = if child.name == "thread" {
            compact_thread_display(&value)
        } else {
            value
        };
        if value.is_empty() {
            continue;
        }
        let label = columns.get(index).map(String::as_str).unwrap_or_else(|| {
            if child.name == "tagged-backtrace" {
                "stack"
            } else {
                child.name.as_str()
            }
        });
        parts.push(format!("{label}={value}"));
    }
    output::one_line(&parts.join(" "))
}

fn parse_schema_columns(xml: &[u8]) -> Result<Vec<String>> {
    let mut reader = Reader::from_reader(Cursor::new(xml));
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut in_col = false;
    let mut field = "";
    let mut mnemonic = String::new();
    let mut display_name = String::new();
    let mut engineering_type = String::new();
    let mut columns = Vec::new();

    loop {
        match reader.read_event_into(&mut buf)? {
            Event::Start(e) => match e.name().as_ref() {
                b"col" => {
                    in_col = true;
                    mnemonic.clear();
                    display_name.clear();
                    engineering_type.clear();
                }
                b"mnemonic" if in_col => field = "mnemonic",
                b"name" if in_col => field = "name",
                b"engineering-type" if in_col => field = "engineering-type",
                _ => {}
            },
            Event::Text(e) if in_col => {
                let raw = String::from_utf8_lossy(e.as_ref());
                let text = quick_xml::escape::unescape(&raw)
                    .map(|text| text.into_owned())
                    .unwrap_or_else(|_| raw.into_owned());
                match field {
                    "mnemonic" => mnemonic.push_str(text.trim()),
                    "name" => display_name.push_str(text.trim()),
                    "engineering-type" => engineering_type.push_str(text.trim()),
                    _ => {}
                }
            }
            Event::End(e) => match e.name().as_ref() {
                b"mnemonic" | b"name" | b"engineering-type" => field = "",
                b"col" if in_col => {
                    let label = if !mnemonic.is_empty() {
                        mnemonic.clone()
                    } else if !display_name.is_empty() {
                        display_name.to_ascii_lowercase().replace(' ', "-")
                    } else {
                        engineering_type.clone()
                    };
                    columns.push(label);
                    in_col = false;
                }
                b"schema" => break,
                _ => {}
            },
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }
    Ok(columns)
}

fn xml_attr_parts(node: &XmlNode, skip: &[&str]) -> Vec<String> {
    node.attrs
        .iter()
        .filter(|(key, value)| !skip.contains(&key.as_str()) && !value.trim().is_empty())
        .map(|(key, value)| format!("{key}={value}"))
        .collect()
}

fn canonical_xml_node(node: &XmlNode, refs: &HashMap<String, String>) -> String {
    if let Some(ref_id) = node.attr("ref") {
        if let Some(value) = refs.get(ref_id) {
            return value.clone();
        }
    }

    match node.name.as_str() {
        "tagged-backtrace" | "backtrace" => {
            let frames = node
                .children
                .iter()
                .map(|child| canonical_xml_node(child, refs))
                .filter(|value| !value.is_empty())
                .collect::<Vec<_>>()
                .join(" < ");
            if !frames.is_empty() {
                return frames;
            }
        }
        "frame" => return canonical_frame_node(node, refs),
        "binary" => return canonical_binary_node(node),
        _ => {}
    }

    let fmt = node
        .attr("fmt")
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if let Some(fmt) = fmt {
        let extras = xml_attr_parts(node, &["id", "ref", "fmt"]);
        return if extras.is_empty() {
            fmt.to_string()
        } else {
            format!("{} {}", fmt, extras.join(" "))
        };
    }

    let name = node
        .attr("name")
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let text = node.text.trim();
    let child_text = node
        .children
        .iter()
        .map(|child| {
            let value = canonical_xml_node(child, refs);
            if value.is_empty() {
                value
            } else {
                format!("{}={value}", child.name)
            }
        })
        .filter(|value| !value.is_empty())
        .collect::<Vec<_>>()
        .join(" ");

    let mut base = if let Some(name) = name {
        name.to_string()
    } else if !text.is_empty() {
        text.to_string()
    } else {
        child_text.clone()
    };
    if !child_text.is_empty() && !base.contains(&child_text) && base != child_text {
        if !base.is_empty() {
            base.push(' ');
        }
        base.push_str(&child_text);
    }

    let extras = xml_attr_parts(node, &["id", "ref", "fmt", "name"]);
    if !extras.is_empty() {
        if !base.is_empty() {
            base.push(' ');
        }
        base.push_str(&extras.join(" "));
    }
    base
}

fn canonical_frame_node(node: &XmlNode, refs: &HashMap<String, String>) -> String {
    let mut name = node
        .attr("name")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| node.text.trim())
        .to_string();
    let addr = node.attr("addr").unwrap_or("");
    if name.is_empty() {
        name = addr.to_string();
    } else if !addr.is_empty()
        && (name == "<deduplicated_symbol>" || name.starts_with("0x"))
        && name != addr
    {
        name = format!("{name}@{addr}");
    }

    if let Some(binary) = node.children.iter().find(|child| child.name == "binary") {
        let binary = canonical_xml_node(binary, refs);
        if !binary.is_empty() {
            return format!("{name} [{binary}]");
        }
    }
    name
}

fn canonical_binary_node(node: &XmlNode) -> String {
    if let Some(name) = node
        .attr("name")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return name.to_string();
    }
    if let Some(path) = node
        .attr("path")
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Path::new(path)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(path)
            .to_string();
    }
    node.text.trim().to_string()
}

fn resolve_xml_ref(reference: &quick_xml::events::BytesRef<'_>) -> String {
    if let Ok(Some(ch)) = reference.resolve_char_ref() {
        return ch.to_string();
    }
    match reference.as_ref() {
        b"lt" => "<".to_string(),
        b"gt" => ">".to_string(),
        b"amp" => "&".to_string(),
        b"quot" => "\"".to_string(),
        b"apos" => "'".to_string(),
        other => format!("&{};", String::from_utf8_lossy(other)),
    }
}

fn indexed_row_from_parsed(
    preset: Preset,
    schema: &SchemaRef,
    row_index: usize,
    evidence_id: String,
    flat_text: String,
) -> IndexedRow {
    let percent_hint = max_percent(&flat_text);
    let time_ms_hint = max_time_ms(&flat_text);
    let score = score_row_for_preset(
        preset,
        &schema.schema_name,
        &flat_text,
        percent_hint,
        time_ms_hint,
        row_index,
    );
    IndexedRow {
        evidence_id,
        preset: preset.as_str().to_string(),
        run: schema.run.clone(),
        table_index: schema.table_index,
        schema_name: schema.schema_name.clone(),
        row_index,
        symbol_hint: symbol_hint_for_preset(preset, &flat_text),
        module_hint: module_hint_for_preset(preset, &flat_text),
        thread_hint: thread_hint(&flat_text),
        score: score_for_output(preset, score),
        percent_hint: percent_hint.map(round2),
        time_ms_hint: time_ms_hint.map(round2),
        flat_text,
    }
}

fn findings_from_rows(
    preset: Preset,
    trace: &Path,
    rows: Vec<IndexedRow>,
    excerpt_budget: usize,
) -> Vec<Finding> {
    rows.iter()
        .enumerate()
        .map(|(idx, row)| finding_from_row(preset, trace, row, idx + 1, excerpt_budget))
        .collect()
}

#[derive(Debug, Clone)]
struct CpuAgg {
    symbol: String,
    module: Option<String>,
    thread: Option<String>,
    total_weight: f64,
    unit: &'static str,
    sample_count: usize,
    first_evidence: String,
    first_schema: String,
    first_excerpt: String,
}

fn cpu_findings_from_rows(
    _trace: &Path,
    rows: Vec<IndexedRow>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    cpu_aggs_from_rows(&rows)
        .into_iter()
        .take(limit)
        .enumerate()
        .map(|(idx, row)| Finding {
            id: format!("cpu.hotspot.{}", idx + 1),
            severity: if row.total_weight >= high_cpu_threshold(row.unit) {
                "high"
            } else if row.total_weight >= medium_cpu_threshold(row.unit) {
                "medium"
            } else {
                "low"
            },
            title: row.symbol.clone(),
            symbol: Some(row.symbol),
            module: row.module,
            thread: row.thread.as_deref().map(compact_thread_display),
            score: row.total_weight,
            percent_hint: None,
            time_ms_hint: if row.unit == "ms" {
                Some(row.total_weight)
            } else {
                None
            },
            schema: row.first_schema,
            evidence: row.first_evidence.clone(),
            excerpt: output::truncate_chars(
                &format!(
                    "cpu={} samples={}",
                    format_cpu_weight(row.total_weight, row.unit),
                    row.sample_count
                ),
                excerpt_budget.max(96),
            ),
            next: String::new(),
        })
        .collect()
}

#[derive(Debug, Clone)]
struct ConcurrencyAgg {
    title: String,
    actor: Option<String>,
    state: Option<String>,
    thread: Option<String>,
    total_ms: f64,
    count: usize,
    first_evidence: String,
    first_schema: String,
}

fn concurrency_findings_from_rows(
    _trace: &Path,
    rows: Vec<IndexedRow>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    let mut aggs = HashMap::<String, ConcurrencyAgg>::new();
    for row in rows {
        let task = attr_value(&row.flat_text, "task");
        let actor = attr_value(&row.flat_text, "actor")
            .or_else(|| attr_value(&row.flat_text, "enqueued-actor"));
        let state = attr_value(&row.flat_text, "state")
            .or_else(|| attr_value(&row.flat_text, "thread-state"));
        let base_title = task
            .clone()
            .or_else(|| actor.clone())
            .or_else(|| state.clone())
            .unwrap_or_else(|| row.schema_name.clone());
        let state_label = state.as_deref().map(|state| {
            let lower = state.to_ascii_lowercase();
            if lower == "continuation" {
                "continuation wait"
            } else if lower.contains("suspend") {
                "suspended"
            } else if lower.contains("running") {
                "running"
            } else {
                state
            }
        });
        let title = state_label
            .map(|label| format!("{base_title} {label}"))
            .unwrap_or(base_title);
        let key = format!(
            "{}|{}|{}|{}",
            row.schema_name,
            task.as_deref().unwrap_or(""),
            actor.as_deref().unwrap_or(""),
            state.as_deref().unwrap_or("")
        );
        let entry = aggs.entry(key).or_insert_with(|| ConcurrencyAgg {
            title,
            actor,
            state,
            thread: row.thread_hint.clone(),
            total_ms: 0.0,
            count: 0,
            first_evidence: row.evidence_id.clone(),
            first_schema: row.schema_name.clone(),
        });
        entry.total_ms += row.time_ms_hint.unwrap_or(0.0);
        entry.count += 1;
    }

    let mut rows = aggs.into_values().collect::<Vec<_>>();
    rows.sort_by(|a, b| {
        concurrency_agg_score(b)
            .total_cmp(&concurrency_agg_score(a))
            .then(b.count.cmp(&a.count))
    });
    rows.into_iter()
        .take(limit)
        .enumerate()
        .map(|(index, agg)| {
            let score = concurrency_agg_score(&agg);
            let sample_metric = agg.first_schema.starts_with("SwiftConcurrecy");
            Finding {
                id: format!("concurrency.hotspot.{}", index + 1),
                severity: if score >= 500.0 {
                    "high"
                } else if score >= 50.0 {
                    "medium"
                } else {
                    "low"
                },
                title: output::truncate_chars(&agg.title, 96),
                symbol: None,
                module: agg.actor.clone(),
                thread: agg.thread.as_deref().map(compact_thread_display),
                score: round1(score),
                percent_hint: None,
                time_ms_hint: Some(round2(agg.total_ms)),
                schema: agg.first_schema,
                evidence: agg.first_evidence,
                excerpt: output::truncate_chars(
                    &format!(
                        "{}={} n={}",
                        if sample_metric { "cpu" } else { "dur" },
                        round2(agg.total_ms),
                        agg.count
                    ),
                    excerpt_budget.max(96),
                ),
                next: String::new(),
            }
        })
        .collect()
}

fn concurrency_agg_score(agg: &ConcurrencyAgg) -> f64 {
    let interesting = agg
        .state
        .as_deref()
        .map(|state| {
            let state = state.to_ascii_lowercase();
            state.contains("blocked")
                || state.contains("suspended")
                || state.contains("cancelled")
                || state.contains("waiting")
        })
        .unwrap_or(false);
    agg.total_ms * 20.0 + agg.count as f64 + if interesting { 500.0 } else { 0.0 }
}

#[derive(Debug, Clone)]
struct LeakAgg {
    object: String,
    frame: String,
    library: String,
    total_bytes: f64,
    count: usize,
    max_size: f64,
    first_evidence: String,
}

#[derive(Debug, Clone)]
struct MemoryAllocAgg {
    category: String,
    categories: HashMap<String, usize>,
    caller: String,
    library: String,
    total_bytes: f64,
    live_bytes: f64,
    count: usize,
    live_count: usize,
    first_evidence: String,
    first_schema: String,
}

fn memory_findings_from_rows(
    rows: Vec<IndexedRow>,
    target: Option<&str>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    let mut stats = Vec::<IndexedRow>::new();
    let mut allocs = HashMap::<String, MemoryAllocAgg>::new();
    let mut leaks = HashMap::<String, LeakAgg>::new();
    let mut other = Vec::<IndexedRow>::new();

    for row in rows {
        if row.schema_name == "leaks.leaks" {
            let object = first_attr(&row.flat_text, &["leaked-object", "object", "type"])
                .unwrap_or_else(|| "unknown".to_string());
            let frame = first_attr(&row.flat_text, &["responsible-frame", "caller"])
                .unwrap_or_else(|| "unknown".to_string());
            let library =
                first_attr(&row.flat_text, &["responsible-library", "library"]).unwrap_or_default();
            let key = format!("{object}|{frame}|{library}");
            let size = numeric_attr(&row.flat_text, &["size", "bytes"]).unwrap_or(0.0);
            let count = numeric_attr(&row.flat_text, &["count"])
                .unwrap_or(1.0)
                .max(1.0);
            let entry = leaks.entry(key).or_insert_with(|| LeakAgg {
                object,
                frame,
                library,
                total_bytes: 0.0,
                count: 0,
                max_size: 0.0,
                first_evidence: row.evidence_id.clone(),
            });
            entry.total_bytes += size * count;
            entry.count += count as usize;
            entry.max_size = entry.max_size.max(size);
        } else if row.schema_name == "allocations.allocations-list" {
            let category =
                first_attr(&row.flat_text, &["category"]).unwrap_or_else(|| "unknown".to_string());
            let caller = first_attr(&row.flat_text, &["responsible-caller"])
                .filter(|caller| !caller.contains("Call stack limit reached"))
                .unwrap_or_else(|| "unknown".to_string());
            let library = first_attr(&row.flat_text, &["responsible-library"]).unwrap_or_default();
            let key = format!("{caller}|{library}");
            let size = numeric_attr(&row.flat_text, &["size"]).unwrap_or(0.0);
            let live = attr_value(&row.flat_text, "live")
                .map(|value| value == "true")
                .unwrap_or(false);
            let entry = allocs.entry(key).or_insert_with(|| MemoryAllocAgg {
                category: category.clone(),
                categories: HashMap::new(),
                caller,
                library,
                total_bytes: 0.0,
                live_bytes: 0.0,
                count: 0,
                live_count: 0,
                first_evidence: row.evidence_id.clone(),
                first_schema: row.schema_name.clone(),
            });
            *entry.categories.entry(category).or_insert(0) += 1;
            entry.total_bytes += size;
            entry.count += 1;
            if live {
                entry.live_bytes += size;
                entry.live_count += 1;
            }
        } else if row.schema_name == "allocations.statistics" {
            stats.push(row);
        } else {
            other.push(row);
        }
    }

    if stats.iter().any(|row| {
        attr_value(&row.flat_text, "category").as_deref() == Some("All Heap & Anonymous VM")
    }) {
        stats.retain(|row| {
            attr_value(&row.flat_text, "category").as_deref() != Some("All Heap Allocations")
        });
    }
    stats.sort_by(|a, b| {
        memory_stats_score(&b.flat_text)
            .total_cmp(&memory_stats_score(&a.flat_text))
            .then(a.row_index.cmp(&b.row_index))
    });
    other.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then(a.row_index.cmp(&b.row_index))
    });
    let mut callers = allocs.into_values().collect::<Vec<_>>();
    callers.sort_by(|a, b| {
        memory_alloc_score(b, target)
            .total_cmp(&memory_alloc_score(a, target))
            .then(b.count.cmp(&a.count))
    });
    let mut leaks = leaks.into_values().collect::<Vec<_>>();
    leaks.sort_by(|a, b| {
        leak_score(b, target)
            .total_cmp(&leak_score(a, target))
            .then(b.count.cmp(&a.count))
    });

    let leaks_take = (limit / 3).clamp(1, 3).min(leaks.len());
    let stats_take = if callers.is_empty() {
        limit.saturating_sub(leaks_take)
    } else {
        (limit / 3).clamp(1, 2)
    };
    let mut out = Vec::new();
    for agg in leaks.into_iter().take(leaks_take) {
        out.push(leak_finding(&agg, target, out.len() + 1, excerpt_budget));
    }
    for row in stats.into_iter().take(stats_take) {
        out.push(memory_stats_finding(&row, out.len() + 1, excerpt_budget));
    }
    for agg in callers.into_iter().take(limit.saturating_sub(out.len())) {
        out.push(memory_alloc_finding(
            &agg,
            target,
            out.len() + 1,
            excerpt_budget,
        ));
    }
    for row in other.into_iter().take(limit.saturating_sub(out.len())) {
        out.push(memory_stats_finding(&row, out.len() + 1, excerpt_budget));
    }
    out
}

fn leak_score(agg: &LeakAgg, target: Option<&str>) -> f64 {
    let target_boost = target
        .filter(|target| agg.library.eq_ignore_ascii_case(target) || agg.frame.contains(target))
        .map(|_| 500.0)
        .unwrap_or(0.0);
    agg.total_bytes / 1024.0 + agg.count as f64 * 10.0 + target_boost
}

fn leak_finding(
    agg: &LeakAgg,
    target: Option<&str>,
    index: usize,
    excerpt_budget: usize,
) -> Finding {
    let frame_label = if agg.frame.starts_with("swift::swift_slowAllocTyped") {
        "Swift runtime"
    } else {
        agg.frame.as_str()
    };
    let title = if frame_label == "unknown" || frame_label == agg.object {
        format!("{} leak", agg.object)
    } else {
        format!("{} leak in {}", agg.object, frame_label)
    };
    let target_match = target.is_some_and(|target| {
        agg.library.eq_ignore_ascii_case(target) || agg.frame.contains(target)
    });
    let severity = if target_match {
        if agg.total_bytes >= 16.0 * 1024.0 || agg.count >= 5 {
            "high"
        } else {
            "medium"
        }
    } else if agg.total_bytes >= 1024.0 * 1024.0 {
        "high"
    } else if agg.total_bytes >= 64.0 * 1024.0 || agg.count >= 500 {
        "medium"
    } else {
        "low"
    };
    Finding {
        id: format!("memory.hotspot.{index}"),
        severity,
        title: output::truncate_chars(&title, 96),
        symbol: None,
        module: (!agg.library.is_empty()).then(|| agg.library.clone()),
        thread: None,
        score: round1(agg.total_bytes / 1024.0 + agg.count as f64),
        percent_hint: None,
        time_ms_hint: None,
        schema: "leaks.leaks".to_string(),
        evidence: agg.first_evidence.clone(),
        excerpt: output::truncate_chars(
            &format!(
                "leaked={} n={} peak={}",
                format_bytes_compact(agg.total_bytes),
                agg.count,
                format_bytes_compact(agg.max_size)
            ),
            excerpt_budget.max(96),
        ),
        next: String::new(),
    }
}

fn memory_categories(agg: &MemoryAllocAgg) -> String {
    let mut categories = agg.categories.iter().collect::<Vec<_>>();
    categories.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
    let categories = categories
        .into_iter()
        .take(2)
        .map(|(category, _)| output::truncate_chars(category, 24))
        .collect::<Vec<_>>();
    categories.join("+")
}

fn memory_stats_score(text: &str) -> f64 {
    let persistent = numeric_attr(text, &["persistent-bytes", "resident-size", "dirty-size"])
        .unwrap_or(0.0)
        / 1_048_576.0;
    let transient =
        numeric_attr(text, &["transient-bytes", "total-bytes"]).unwrap_or(0.0) / 1_048_576.0;
    persistent * 100.0 + transient * 2.0
}

fn memory_alloc_score(agg: &MemoryAllocAgg, target: Option<&str>) -> f64 {
    let live_mb = agg.live_bytes / 1_048_576.0;
    let total_mb = agg.total_bytes / 1_048_576.0;
    let target_boost = target
        .filter(|target| agg.library.eq_ignore_ascii_case(target) || agg.caller.contains(target))
        .map(|_| 250.0)
        .unwrap_or(0.0);
    live_mb * 100.0 + total_mb * 2.0 + (agg.count as f64).ln_1p() * 10.0 + target_boost
}

fn memory_stats_finding(row: &IndexedRow, index: usize, excerpt_budget: usize) -> Finding {
    let live = numeric_attr(
        &row.flat_text,
        &["persistent-bytes", "resident-size", "dirty-size"],
    )
    .unwrap_or(0.0);
    let transient =
        numeric_attr(&row.flat_text, &["transient-bytes", "total-bytes"]).unwrap_or(0.0);
    let title = first_attr(&row.flat_text, &["category", "name", "type"]).unwrap_or_else(|| {
        row.symbol_hint
            .clone()
            .unwrap_or_else(|| row.schema_name.clone())
    });
    let mut excerpt = memory_excerpt(&row.flat_text);
    let category_prefix = format!("cat={title}");
    if let Some(rest) = excerpt.strip_prefix(&category_prefix) {
        excerpt = rest.trim_start().to_string();
    }
    Finding {
        id: format!("memory.hotspot.{index}"),
        severity: if live >= 512.0 * 1024.0 * 1024.0 || transient >= 1024.0 * 1024.0 * 1024.0 {
            "high"
        } else if live >= 64.0 * 1024.0 * 1024.0 || transient >= 256.0 * 1024.0 * 1024.0 {
            "medium"
        } else {
            "low"
        },
        title: output::truncate_chars(&title, 96),
        symbol: None,
        module: None,
        thread: row.thread_hint.as_deref().map(compact_thread_display),
        score: round1(memory_stats_score(&row.flat_text)),
        percent_hint: None,
        time_ms_hint: None,
        schema: row.schema_name.clone(),
        evidence: row.evidence_id.clone(),
        excerpt: output::truncate_chars(&excerpt, excerpt_budget.max(96)),
        next: String::new(),
    }
}

fn memory_alloc_finding(
    agg: &MemoryAllocAgg,
    target: Option<&str>,
    index: usize,
    excerpt_budget: usize,
) -> Finding {
    let known_caller = agg.caller != "unknown";
    let title = if known_caller {
        agg.caller.clone()
    } else {
        agg.category.clone()
    };
    Finding {
        id: format!("memory.hotspot.{index}"),
        severity: if agg.live_bytes >= 512.0 * 1024.0 * 1024.0
            || agg.total_bytes >= 1024.0 * 1024.0 * 1024.0
        {
            "high"
        } else if agg.live_bytes >= 64.0 * 1024.0 * 1024.0
            || agg.total_bytes >= 256.0 * 1024.0 * 1024.0
        {
            "medium"
        } else {
            "low"
        },
        title: output::truncate_chars(&title, 96),
        symbol: Some(format!("live {}", format_bytes_compact(agg.live_bytes))),
        module: (!agg.library.is_empty()).then(|| agg.library.clone()),
        thread: None,
        score: round1(memory_alloc_score(agg, target)),
        percent_hint: None,
        time_ms_hint: None,
        schema: agg.first_schema.clone(),
        evidence: agg.first_evidence.clone(),
        excerpt: output::truncate_chars(
            &format!(
                "live={} total={} n={} live-n={} cat={}",
                format_bytes_compact(agg.live_bytes),
                format_bytes_compact(agg.total_bytes),
                agg.count,
                agg.live_count,
                memory_categories(agg),
            ),
            excerpt_budget.max(96),
        ),
        next: String::new(),
    }
}

fn uses_event_aggregation(preset: Preset) -> bool {
    matches!(
        preset,
        Preset::File | Preset::Data | Preset::Gpu | Preset::Oslog | Preset::Network
    )
}

#[derive(Debug, Clone)]
struct EventAgg {
    key: String,
    title: String,
    detail: String,
    module: Option<String>,
    thread: Option<String>,
    total_ms: f64,
    max_ms: f64,
    count: usize,
    error_count: usize,
    bytes: f64,
    weighted_ms_total: f64,
    weight_total: f64,
    first_evidence: String,
    first_schema: String,
    representative: String,
}

struct EventDescriptor {
    key: String,
    title: String,
    detail: String,
    module: Option<String>,
}

fn gpu_overview_duration_schema(schema: &str) -> bool {
    schema.contains("duration-metric") || schema.contains("interval-metric")
}

fn event_aggs_from_rows(preset: Preset, rows: Vec<IndexedRow>) -> HashMap<String, EventAgg> {
    let mut aggs = HashMap::<String, EventAgg>::new();
    for row in rows {
        let Some(desc) = event_descriptor(preset, &row) else {
            continue;
        };
        let gpu_overview =
            preset == Preset::Gpu && row.schema_name.starts_with("metal-perf-overview-");
        let ms = if gpu_overview {
            if gpu_overview_duration_schema(&row.schema_name) {
                numeric_attr(&row.flat_text, &["value-in-ms", "metric-value"]).unwrap_or(0.0)
            } else {
                numeric_attr(&row.flat_text, &["metric-value"]).unwrap_or(0.0)
            }
        } else {
            row.time_ms_hint.unwrap_or(0.0)
        };
        let is_error = row_is_error(preset, &row.flat_text);
        let key = desc.key.clone();
        let entry = aggs.entry(key.clone()).or_insert_with(|| EventAgg {
            key,
            title: desc.title,
            detail: desc.detail,
            module: desc.module.or_else(|| row.module_hint.clone()),
            thread: row.thread_hint.as_deref().map(compact_thread_display),
            total_ms: 0.0,
            max_ms: 0.0,
            count: 0,
            error_count: 0,
            bytes: 0.0,
            weighted_ms_total: 0.0,
            weight_total: 0.0,
            first_evidence: row.evidence_id.clone(),
            first_schema: row.schema_name.clone(),
            representative: row.flat_text.clone(),
        });
        let overview_duration = gpu_overview && gpu_overview_duration_schema(&row.schema_name);
        let primary_variant = !overview_duration
            || numeric_attr(&row.flat_text, &["metric-variant"])
                .map(|variant| variant == 0.0)
                .unwrap_or(true);
        let frame_count = numeric_attr(&row.flat_text, &["number-of-frames"]).unwrap_or(0.0);
        entry.max_ms = entry.max_ms.max(ms);
        if primary_variant {
            entry.total_ms += ms;
            entry.count += 1;
            entry.error_count += usize::from(is_error);
            if overview_duration {
                entry.weighted_ms_total += ms * frame_count;
                entry.weight_total += frame_count;
            }
            entry.bytes += if gpu_overview {
                frame_count
            } else if preset == Preset::Network {
                ["bytes-in", "bytes-out", "rx-bytes", "tx-bytes"]
                    .iter()
                    .map(|key| numeric_attr(&row.flat_text, &[*key]).unwrap_or(0.0))
                    .sum()
            } else {
                numeric_attr(
                    &row.flat_text,
                    &[
                        "bytes",
                        "byte-count",
                        "fetch-count",
                        "allocated-size",
                        "size-in-bytes",
                    ],
                )
                .unwrap_or(0.0)
            };
        }
    }

    aggs
}

fn sorted_event_aggs(preset: Preset, aggs: HashMap<String, EventAgg>) -> Vec<EventAgg> {
    let mut rows = aggs.into_values().collect::<Vec<_>>();
    rows.sort_by(|a, b| {
        event_agg_score(preset, b)
            .total_cmp(&event_agg_score(preset, a))
            .then(b.count.cmp(&a.count))
            .then(a.key.cmp(&b.key))
    });
    rows
}

fn event_agg_finding(
    preset: Preset,
    index: usize,
    agg: &EventAgg,
    excerpt_budget: usize,
) -> Finding {
    let score = event_agg_score(preset, agg);
    let excerpt = output::truncate_chars(&event_excerpt(preset, agg), excerpt_budget.max(96));
    Finding {
        id: format!("{}.hotspot.{}", preset.as_str(), index + 1),
        severity: event_severity(preset, agg),
        title: output::truncate_chars(&agg.title, 96),
        symbol: None,
        module: agg.module.clone(),
        thread: agg.thread.clone(),
        score: round1(score),
        percent_hint: None,
        time_ms_hint: (agg.total_ms > 0.0
            && (preset != Preset::Gpu
                || !agg.first_schema.starts_with("metal-perf-overview-")
                || gpu_overview_duration_schema(&agg.first_schema)))
        .then(|| {
            if preset == Preset::Gpu && gpu_overview_duration_schema(&agg.first_schema) {
                round2(agg.max_ms)
            } else {
                round2(agg.total_ms)
            }
        }),
        schema: agg.first_schema.clone(),
        evidence: agg.first_evidence.clone(),
        excerpt,
        next: String::new(),
    }
}

fn event_findings_from_rows(
    preset: Preset,
    rows: Vec<IndexedRow>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    let mut aggs = sorted_event_aggs(preset, event_aggs_from_rows(preset, rows));
    if preset == Preset::Gpu
        && aggs
            .iter()
            .any(|agg| agg.first_schema.starts_with("metal-perf-overview-"))
    {
        let has_impact = aggs.iter().any(|agg| {
            agg.first_schema.starts_with("metal-perf-overview-")
                && (agg.total_ms.abs() > f64::EPSILON
                    || agg.max_ms.abs() > f64::EPSILON
                    || agg.bytes.abs() > f64::EPSILON
                    || agg.error_count > 0)
        });
        if has_impact {
            aggs.retain(|agg| {
                !agg.first_schema.starts_with("metal-perf-overview-")
                    || agg.total_ms.abs() > f64::EPSILON
                    || agg.max_ms.abs() > f64::EPSILON
                    || agg.bytes.abs() > f64::EPSILON
                    || agg.error_count > 0
            });
        }
    }
    aggs.into_iter()
        .take(limit)
        .enumerate()
        .map(|(index, agg)| event_agg_finding(preset, index, &agg, excerpt_budget))
        .collect()
}

#[derive(Debug, Clone)]
struct NetworkTaskInfo {
    process: String,
    host: String,
    method: String,
    path: String,
    caller: Option<String>,
}

#[derive(Debug, Clone)]
struct NetworkAgg {
    title: String,
    process: String,
    caller: Option<String>,
    total_ms: f64,
    max_ms: f64,
    count: usize,
    error_count: usize,
    first_evidence: String,
    schema: String,
    state: Option<String>,
}

fn network_findings_from_rows(
    rows: Vec<IndexedRow>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    let mut tasks = HashMap::<String, NetworkTaskInfo>::new();
    for row in &rows {
        if row.schema_name != "com-apple-cfnetwork-task-intervals" {
            continue;
        }
        let Some(uuid) = attr_value(&row.flat_text, "task-uuid") else {
            continue;
        };
        tasks.insert(
            uuid,
            NetworkTaskInfo {
                process: process_hint(&row.flat_text).unwrap_or_default(),
                host: first_attr(&row.flat_text, &["host", "server-ip"]).unwrap_or_default(),
                method: attr_value(&row.flat_text, "http-method")
                    .unwrap_or_else(|| "HTTP".to_string()),
                path: first_attr(&row.flat_text, &["http-path", "url"])
                    .unwrap_or_else(|| "request".to_string()),
                caller: app_frame_caller(row),
            },
        );
    }

    let mut transactions = HashMap::<String, NetworkAgg>::new();
    let mut states = HashMap::<String, NetworkAgg>::new();
    let mut saw_transaction_rows = false;
    for row in &rows {
        match row.schema_name.as_str() {
            "com-apple-cfnetwork-transaction-intervals" => {
                saw_transaction_rows = true;
                let uuid = attr_value(&row.flat_text, "unique-task-id").unwrap_or_default();
                let task = tasks.get(&uuid);
                let status = attr_value(&row.flat_text, "http-status-code")
                    .unwrap_or_else(|| "unknown".to_string());
                let process = task
                    .map(|task| task.process.clone())
                    .filter(|process| !process.is_empty())
                    .or_else(|| process_hint(&row.flat_text))
                    .unwrap_or_default();
                let method = task
                    .map(|task| task.method.clone())
                    .unwrap_or_else(|| "HTTP".to_string());
                let path = task
                    .map(|task| task.path.clone())
                    .unwrap_or_else(|| "request".to_string());
                let host = task.map(|task| task.host.clone()).unwrap_or_default();
                let caller = task.and_then(|task| task.caller.clone());
                let endpoint = if path.is_empty() || path == "request" {
                    host.clone()
                } else {
                    path.clone()
                };
                let key = format!("{method}|{endpoint}|{status}|{process}|{host}");
                let entry = transactions.entry(key).or_insert_with(|| NetworkAgg {
                    title: output::truncate_chars(&format!("{method} {endpoint} {status}"), 96),
                    process,
                    caller,
                    total_ms: 0.0,
                    max_ms: 0.0,
                    count: 0,
                    error_count: 0,
                    first_evidence: row.evidence_id.clone(),
                    schema: row.schema_name.clone(),
                    state: None,
                });
                let ms = row.time_ms_hint.unwrap_or(0.0);
                entry.total_ms += ms;
                entry.max_ms = entry.max_ms.max(ms);
                entry.count += 1;
                entry.error_count += usize::from(
                    status
                        .parse::<u16>()
                        .map(|status| status >= 400)
                        .unwrap_or(false),
                );
            }
            "com-apple-cfnetwork-transaction-states" => {
                let state =
                    attr_value(&row.flat_text, "state").unwrap_or_else(|| "unknown".to_string());
                let host = attr_value(&row.flat_text, "host").unwrap_or_default();
                let process = process_hint(&row.flat_text).unwrap_or_default();
                let key = format!("{state}|{host}|{process}");
                let entry = states.entry(key).or_insert_with(|| NetworkAgg {
                    title: if host.is_empty() {
                        state.clone()
                    } else {
                        format!("{state} {host}")
                    },
                    process,
                    caller: None,
                    total_ms: 0.0,
                    max_ms: 0.0,
                    count: 0,
                    error_count: 0,
                    first_evidence: row.evidence_id.clone(),
                    schema: row.schema_name.clone(),
                    state: Some(state),
                });
                let ms = row.time_ms_hint.unwrap_or(0.0);
                entry.total_ms += ms;
                entry.max_ms = entry.max_ms.max(ms);
                entry.count += 1;
            }
            _ => {}
        }
    }

    if !saw_transaction_rows {
        return event_findings_from_rows(Preset::Network, rows, limit, excerpt_budget);
    }

    fn network_score(agg: &NetworkAgg) -> f64 {
        let state_weight = match agg.state.as_deref().map(str::to_ascii_lowercase) {
            Some(state) if state.contains("blocked") || state.contains("waiting") => 12.0,
            Some(_) => 2.0,
            None => 8.0,
        };
        agg.total_ms * state_weight
            + agg.max_ms * 5.0
            + agg.error_count as f64 * 50.0
            + agg.count as f64
    }

    let mut aggs = transactions
        .into_values()
        .chain(states.into_values())
        .collect::<Vec<_>>();
    aggs.sort_by(|a, b| {
        network_score(b)
            .total_cmp(&network_score(a))
            .then(b.count.cmp(&a.count))
            .then(a.title.cmp(&b.title))
    });
    aggs.into_iter()
        .take(limit)
        .enumerate()
        .map(|(index, agg)| {
            let score = network_score(&agg);
            let avg_ms = if agg.count > 0 {
                agg.total_ms / agg.count as f64
            } else {
                0.0
            };
            let severity = if agg.error_count > 0 && agg.error_count * 2 >= agg.count {
                "high"
            } else if agg.error_count > 0
                || (agg.state.is_none() && (avg_ms >= 100.0 || agg.max_ms >= 500.0))
                || (agg
                    .state
                    .as_deref()
                    .map(str::to_ascii_lowercase)
                    .is_some_and(|state| {
                        (state.contains("blocked") || state.contains("waiting"))
                            && (agg.total_ms >= 100.0 || agg.max_ms >= 10.0)
                    }))
            {
                "medium"
            } else {
                "low"
            };
            let detail = if agg.state.is_some() {
                format!(
                    "n={} total={} max={}",
                    agg.count,
                    format_duration_ms(agg.total_ms),
                    format_duration_ms(agg.max_ms)
                )
            } else {
                format!(
                    "n={} avg={} max={}{}",
                    agg.count,
                    format_duration_ms(avg_ms),
                    format_duration_ms(agg.max_ms),
                    if agg.error_count > 0 {
                        format!(" err={}", agg.error_count)
                    } else {
                        String::new()
                    }
                )
            };
            Finding {
                id: format!("network.hotspot.{}", index + 1),
                severity,
                title: output::truncate_chars(&agg.title, 96),
                symbol: agg.caller.clone(),
                module: (!agg.process.is_empty()).then(|| agg.process.clone()),
                thread: None,
                score: round1(score),
                percent_hint: None,
                time_ms_hint: (agg.total_ms > 0.0).then(|| round2(agg.total_ms)),
                schema: agg.schema.clone(),
                evidence: agg.first_evidence.clone(),
                excerpt: output::truncate_chars(&detail, excerpt_budget.max(96)),
                next: String::new(),
            }
        })
        .collect()
}

fn event_descriptor(preset: Preset, row: &IndexedRow) -> Option<EventDescriptor> {
    match preset {
        Preset::File => {
            let op = first_attr(&row.flat_text, &["syscall", "operation", "name", "type"])
                .unwrap_or_else(|| row.schema_name.clone());
            let caller = app_frame_caller(row).unwrap_or_default();
            let process = process_hint(&row.flat_text);
            let title = if caller.is_empty() {
                op.clone()
            } else {
                format!("{op} in {caller}")
            };
            Some(EventDescriptor {
                key: format!("{}|{}|{}", op, caller, process.as_deref().unwrap_or("")),
                title,
                detail: String::new(),
                module: process,
            })
        }
        Preset::Data => {
            let op = row
                .schema_name
                .strip_prefix("core-data-")
                .unwrap_or(&row.schema_name)
                .to_string();
            let entity = first_attr(
                &row.flat_text,
                &[
                    "fetch-entity",
                    "save-entity",
                    "entity",
                    "relationship",
                    "request",
                ],
            )
            .unwrap_or_else(|| "unknown".to_string());
            let known = entity != "unknown";
            Some(EventDescriptor {
                key: format!("{}|{}", row.schema_name, entity),
                title: if known {
                    format!("{entity} {op}")
                } else {
                    op.clone()
                },
                detail: String::new(),
                module: process_hint(&row.flat_text),
            })
        }
        Preset::Network => {
            let schema = row.schema_name.to_ascii_lowercase();
            if schema == "network-connection-update" {
                return None;
            }
            let serial = first_attr(&row.flat_text, &["connection-serial", "serial-number"])
                .unwrap_or_else(|| row.schema_name.clone());
            let process = first_attr(&row.flat_text, &["process", "process-name"]);
            let conn = first_attr(
                &row.flat_text,
                &["description", "local-address", "remote-address"],
            )
            .unwrap_or_default();
            let title = process.clone().unwrap_or_else(|| {
                if conn.is_empty() {
                    row.schema_name.clone()
                } else {
                    conn.clone()
                }
            });
            let mut detail = String::new();
            if process.is_some() && !conn.is_empty() {
                detail.push_str(&format!("conn={}", output::truncate_chars(&conn, 90)));
            }
            if let Some(rtt) = first_attr(&row.flat_text, &["avg-round-trip", "average-rtt"]) {
                if !detail.is_empty() {
                    detail.push(' ');
                }
                detail.push_str(&format!("rtt={rtt}"));
            }
            Some(EventDescriptor {
                key: format!("{}|{}", row.schema_name, serial),
                title,
                detail,
                module: first_attr(&row.flat_text, &["interface", "network-protocol"]),
            })
        }
        Preset::Gpu => {
            let schema = row.schema_name.to_ascii_lowercase();
            if schema.starts_with("metal-perf-overview-") {
                let metric = first_attr(&row.flat_text, &["name", "label"])
                    .unwrap_or_else(|| row.schema_name.clone());
                let process = first_attr(&row.flat_text, &["process-name", "process"]);
                return Some(EventDescriptor {
                    key: format!(
                        "{}|{}|{}",
                        row.schema_name,
                        metric,
                        process.as_deref().unwrap_or("")
                    ),
                    title: metric.clone(),
                    detail: String::new(),
                    module: process,
                });
            }
            if schema == "metal-command-buffer-completed" {
                let process = process_hint(&row.flat_text);
                return Some(EventDescriptor {
                    key: format!("{}|{}", row.schema_name, process.as_deref().unwrap_or("")),
                    title: "GPU command buffers".to_string(),
                    detail: "kind=command-buffers".to_string(),
                    module: process,
                });
            }
            if schema.contains("current-allocated-size") || schema.contains("resource-allocations")
            {
                return None;
            }
            let driver = first_attr(
                &row.flat_text,
                &["gpu-driver-name", "shader-name", "label", "event-label"],
            )
            .unwrap_or_else(|| row.schema_name.clone());
            let event = first_attr(
                &row.flat_text,
                &["event-type", "encoder", "resource-type", "name"],
            )
            .unwrap_or_else(|| "event".to_string());
            let process = process_hint(&row.flat_text);
            let title = if driver == event {
                driver.clone()
            } else {
                format!("{driver} {event}")
            };
            Some(EventDescriptor {
                key: format!(
                    "{}|{}|{}|{}",
                    row.schema_name,
                    driver,
                    event,
                    process.as_deref().unwrap_or("")
                ),
                title,
                detail: String::new(),
                module: process,
            })
        }
        Preset::Oslog => {
            let ty =
                attr_value(&row.flat_text, "message-type").unwrap_or_else(|| "log".to_string());
            let sub =
                attr_value(&row.flat_text, "subsystem").unwrap_or_else(|| "unknown".to_string());
            let cat =
                attr_value(&row.flat_text, "category").unwrap_or_else(|| "default".to_string());
            let fmt = attr_value(&row.flat_text, "format-string")
                .or_else(|| attr_value(&row.flat_text, "message"))
                .unwrap_or_else(|| row.schema_name.clone());
            let process = process_hint(&row.flat_text);
            let label = log_message_label(&fmt);
            Some(EventDescriptor {
                key: format!(
                    "{ty}|{sub}|{cat}|{fmt}|{}",
                    process.as_deref().unwrap_or("")
                ),
                title: if label.is_empty() {
                    format!("{sub}/{cat} {ty}")
                } else {
                    label
                },
                detail: process
                    .map(|process| format!("proc={}", output::truncate_chars(&process, 48)))
                    .unwrap_or_default(),
                module: Some(sub),
            })
        }
        _ => None,
    }
}

fn log_message_label(format: &str) -> String {
    let mut label = format.to_string();
    for placeholder in [
        "%{darwin.errno}d",
        "%{public}s",
        "%{private}s",
        "%{bool}d",
        "%llu",
        "%lld",
        "%lu",
        "%ld",
        "%u",
        "%d",
        "%p",
        "%@",
        "%s",
    ] {
        label = label.replace(placeholder, " ");
    }
    label
        .split_whitespace()
        .filter(|token| {
            token.chars().any(|ch| ch.is_ascii_alphabetic())
                && !matches!(*token, "[C]" | "[C" | "]" | "[]" | "()")
        })
        .collect::<Vec<_>>()
        .join(" ")
        .replace(" :", ":")
        .replace(" ,", ",")
        .replace("( ", "(")
        .replace(" )", ")")
        .trim()
        .trim_end_matches(&['(', ':', ','][..])
        .to_string()
}

fn app_frame_caller(row: &IndexedRow) -> Option<String> {
    let process = process_hint(&row.flat_text)?;
    let process_name = process.split_whitespace().next()?.trim();
    let frames = stack_frame_candidates(&row.flat_text);
    frames
        .iter()
        .find(|(_, binary)| binary.as_deref() == Some(process_name))
        .map(|(symbol, _)| normalize_swift_symbol(symbol))
        .filter(|symbol| plausible_symbol(symbol) && !is_low_signal_symbol(symbol))
        .or_else(|| {
            frames
                .iter()
                .map(|(symbol, _)| normalize_swift_symbol(symbol))
                .find(|symbol| {
                    plausible_symbol(symbol)
                        && !is_low_signal_symbol(symbol)
                        && !is_system_text(symbol)
                })
        })
}

fn row_is_error(preset: Preset, text: &str) -> bool {
    if preset == Preset::Oslog {
        return false;
    }
    if let Some(errno) = first_attr(text, &["errno", "error-number"]) {
        return errno
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect::<String>()
            .parse::<i64>()
            .map(|value| value != 0)
            .unwrap_or(false);
    }
    if let Some(error) = attr_value(text, "error") {
        let lower = error.to_ascii_lowercase();
        return !(lower.is_empty()
            || lower == "0"
            || lower == "none"
            || lower.contains("success")
            || lower.contains("no error"));
    }
    if preset == Preset::File {
        if let Some(signature) = attr_value(text, "signature") {
            return signature.contains("= -") || signature.to_ascii_lowercase().contains("errno");
        }
    }
    false
}

fn gpu_overview_avg_ms(agg: &EventAgg) -> f64 {
    if agg.weight_total > 0.0 {
        agg.weighted_ms_total / agg.weight_total
    } else if agg.count > 0 {
        agg.total_ms / agg.count as f64
    } else {
        0.0
    }
}

fn gpu_overview_additive_metric(agg: &EventAgg) -> bool {
    agg.title.to_ascii_lowercase().contains("skipped frames")
}

fn event_agg_score(preset: Preset, agg: &EventAgg) -> f64 {
    match preset {
        Preset::Oslog => {
            let ty = attr_value(&agg.representative, "message-type")
                .unwrap_or_default()
                .to_ascii_lowercase();
            let sub = attr_value(&agg.representative, "subsystem").unwrap_or_default();
            let base = match ty.as_str() {
                "fault" => 1000.0,
                "error" => 700.0,
                "warning" => 250.0,
                _ => 10.0,
            };
            let platform_multiplier = if sub.starts_with("com.apple.") {
                0.35
            } else {
                1.0
            };
            base * platform_multiplier + (agg.count as f64).ln_1p() * 20.0
        }
        Preset::File => {
            agg.total_ms * 100.0
                + agg.max_ms * 20.0
                + agg.error_count as f64 * 5.0
                + agg.count as f64 * 0.1
                + agg.bytes / 1_048_576.0
        }
        Preset::Data => agg.total_ms * 100.0 + agg.max_ms * 20.0 + agg.count as f64,
        Preset::Gpu if agg.first_schema.starts_with("metal-perf-overview-") => {
            if gpu_overview_duration_schema(&agg.first_schema) {
                gpu_overview_avg_ms(agg) * 100.0 + agg.max_ms * 50.0 + agg.count as f64 * 0.1
            } else if gpu_overview_additive_metric(agg) {
                agg.total_ms * 10.0 + agg.max_ms * 2.0 + agg.count as f64 * 0.1
            } else {
                let avg = if agg.count > 0 {
                    agg.total_ms / agg.count as f64
                } else {
                    0.0
                };
                avg * 2.0 + agg.max_ms + agg.count as f64 * 0.1
            }
        }
        Preset::Gpu => agg.total_ms * 100.0 + agg.max_ms * 10.0 + agg.count as f64,
        Preset::Network => {
            let base = agg.bytes / 1024.0 + agg.count as f64 * 2.0;
            if agg.first_schema == "network-connection-detected" {
                base * 0.2
            } else {
                base
            }
        }
        _ => agg.total_ms + agg.count as f64,
    }
}

fn event_severity(preset: Preset, agg: &EventAgg) -> &'static str {
    if preset == Preset::Oslog {
        let ty = attr_value(&agg.representative, "message-type")
            .unwrap_or_default()
            .to_ascii_lowercase();
        return match ty.as_str() {
            "fault" => "high",
            "error" if agg.count >= 3 => "high",
            "error" => "medium",
            "warning" => "medium",
            _ => "low",
        };
    }
    if preset == Preset::Gpu
        && agg.first_schema.starts_with("metal-perf-overview-")
        && gpu_overview_duration_schema(&agg.first_schema)
    {
        let metric = agg.title.to_ascii_lowercase();
        let peak = agg.max_ms;
        if metric.contains("present lateness") || metric.contains("gpu active") {
            return if peak >= 16.7 {
                "high"
            } else if peak >= 4.0 {
                "medium"
            } else {
                "low"
            };
        }
        if metric.contains("frame interval") || metric.contains("begin to display") {
            return if peak >= 33.0 {
                "high"
            } else if peak >= 20.0 {
                "medium"
            } else {
                "low"
            };
        }
        return "low";
    }
    if preset == Preset::Gpu
        && agg.first_schema.starts_with("metal-perf-overview-")
        && !gpu_overview_duration_schema(&agg.first_schema)
    {
        let metric = agg.title.to_ascii_lowercase();
        if metric.contains("skipped frames") {
            return if agg.max_ms >= 30.0 {
                "high"
            } else if agg.max_ms >= 1.0 {
                "medium"
            } else {
                "low"
            };
        }
        if metric.contains("gpu usage") {
            return if agg.max_ms >= 80.0 {
                "high"
            } else if agg.max_ms >= 30.0 {
                "medium"
            } else {
                "low"
            };
        }
        return "low";
    }
    if preset == Preset::File {
        if agg.max_ms >= 100.0 || agg.total_ms >= 500.0 {
            return "high";
        }
        if agg.max_ms >= 10.0
            || agg.total_ms >= 20.0
            || (agg.error_count >= 50 && agg.total_ms >= 5.0)
        {
            return "medium";
        }
        return "low";
    }
    if agg.max_ms >= 100.0 || agg.total_ms >= 500.0 {
        "high"
    } else if agg.max_ms >= 10.0 || agg.total_ms >= 20.0 || agg.error_count >= 50 {
        "medium"
    } else {
        "low"
    }
}

fn event_detail_suffix(agg: &EventAgg) -> String {
    if agg.detail.is_empty() {
        String::new()
    } else {
        format!(" {}", agg.detail)
    }
}

fn event_excerpt(preset: Preset, agg: &EventAgg) -> String {
    if preset == Preset::Oslog {
        let msg = attr_value(&agg.representative, "message").unwrap_or_default();
        return format!(
            "n={}{} msg={}",
            agg.count,
            event_detail_suffix(agg),
            output::truncate_chars(&msg, 90)
        );
    }
    let mut out = if preset == Preset::Gpu && agg.first_schema == "metal-command-buffer-completed" {
        format!("n={}{}", agg.count, event_detail_suffix(agg))
    } else if preset == Preset::Gpu && agg.first_schema.starts_with("metal-perf-overview-") {
        if gpu_overview_duration_schema(&agg.first_schema) {
            format!(
                "avg={} peak={} n={} frames={}{}",
                format_duration_ms(gpu_overview_avg_ms(agg)),
                format_duration_ms(agg.max_ms),
                agg.count,
                agg.bytes as u64,
                event_detail_suffix(agg)
            )
        } else if gpu_overview_additive_metric(agg) {
            format!(
                "sum={} peak={} n={}{}",
                round2(agg.total_ms),
                round2(agg.max_ms),
                agg.count,
                event_detail_suffix(agg)
            )
        } else {
            let avg = if agg.count > 0 {
                agg.total_ms / agg.count as f64
            } else {
                0.0
            };
            format!(
                "avg={} peak={} n={}{}",
                round2(avg),
                round2(agg.max_ms),
                agg.count,
                event_detail_suffix(agg)
            )
        }
    } else if preset == Preset::Network {
        format!("n={}{}", agg.count, event_detail_suffix(agg))
    } else {
        format!(
            "total={} max={} n={}{}",
            format_duration_ms(agg.total_ms),
            format_duration_ms(agg.max_ms),
            agg.count,
            event_detail_suffix(agg)
        )
    };
    if agg.error_count > 0 {
        out.push_str(&format!(" err={}", agg.error_count));
    }
    let overview_frames = preset == Preset::Gpu
        && agg.first_schema.starts_with("metal-perf-overview-")
        && gpu_overview_duration_schema(&agg.first_schema);
    if agg.bytes > 0.0 && !overview_frames {
        out.push_str(&format!(" bytes={}", format_bytes_compact(agg.bytes)));
    }
    out
}

fn format_duration_ms(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{:.2}s", ms / 1000.0)
    } else if ms >= 1.0 {
        format!("{ms:.0}ms")
    } else if ms > 0.0 {
        format!("{:.0}us", ms * 1000.0)
    } else {
        "0ms".to_string()
    }
}

fn format_bytes_compact(bytes: f64) -> String {
    if bytes >= 1_048_576.0 {
        format!("{:.1}MB", bytes / 1_048_576.0)
    } else if bytes >= 1024.0 {
        format!("{:.0}KB", bytes / 1024.0)
    } else {
        format!("{bytes:.0}B")
    }
}

#[derive(Debug, Clone)]
struct ThreadStateAgg {
    state: String,
    thread: Option<String>,
    total_ms: f64,
    max_ms: f64,
    samples: usize,
    first_evidence: String,
    first_schema: String,
    first_excerpt: String,
}

fn thread_state_findings_from_rows(
    trace: &Path,
    rows: Vec<IndexedRow>,
    target: Option<&str>,
    limit: usize,
    excerpt_budget: usize,
) -> Vec<Finding> {
    let mut aggs = HashMap::<String, ThreadStateAgg>::new();
    for row in rows {
        if target
            .map(|target| !row_matches_target_process(&row.flat_text, target))
            .unwrap_or(false)
        {
            continue;
        }
        let state = thread_state_hint(&row.flat_text).unwrap_or_else(|| row.schema_name.clone());
        if is_low_signal_thread_state(&state) {
            continue;
        }
        let duration = row.time_ms_hint.unwrap_or(1.0);
        let key = format!("{}|{}", state, row.thread_hint.as_deref().unwrap_or(""));
        let entry = aggs.entry(key).or_insert_with(|| ThreadStateAgg {
            state,
            thread: row.thread_hint.as_deref().map(compact_thread_display),
            total_ms: 0.0,
            max_ms: 0.0,
            samples: 0,
            first_evidence: row.evidence_id.clone(),
            first_schema: row.schema_name.clone(),
            first_excerpt: row.flat_text.clone(),
        });
        entry.total_ms += duration;
        entry.max_ms = entry.max_ms.max(duration);
        entry.samples += 1;
    }

    let mut aggs = aggs.into_values().collect::<Vec<_>>();
    aggs.sort_by(|a, b| {
        thread_state_sort_score(b)
            .total_cmp(&thread_state_sort_score(a))
            .then(b.max_ms.total_cmp(&a.max_ms))
            .then(b.samples.cmp(&a.samples))
    });

    aggs.into_iter()
        .take(limit)
        .enumerate()
        .map(|(idx, agg)| Finding {
            id: format!("thread-state.hotspot.{}", idx + 1),
            severity: if agg.max_ms >= 1000.0 || agg.total_ms >= 5000.0 {
                "high"
            } else if agg.max_ms >= 100.0 || agg.total_ms >= 1000.0 {
                "medium"
            } else {
                "low"
            },
            title: format!(
                "{} {}",
                short_thread(agg.thread.as_deref(), &agg.first_excerpt),
                agg.state
            ),
            symbol: Some(agg.state.clone()),
            module: None,
            thread: agg.thread.clone(),
            score: round1(agg.total_ms),
            percent_hint: None,
            time_ms_hint: Some(round1(agg.max_ms)),
            schema: agg.first_schema,
            evidence: agg.first_evidence.clone(),
            excerpt: output::truncate_chars(
                &format!(
                    "state={} total={} max={} samples={} rep={}",
                    agg.state,
                    format_ms(agg.total_ms),
                    format_ms(agg.max_ms),
                    agg.samples,
                    thread_state_excerpt(&agg.first_excerpt)
                ),
                excerpt_budget.max(96),
            ),
            next: format!(
                "aitrace drill {} {} --depth 8 --budget 1000",
                shell_quote(trace),
                agg.first_evidence
            ),
        })
        .collect()
}

fn cpu_aggs_from_rows(rows: &[IndexedRow]) -> Vec<CpuAgg> {
    let threads = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .clamp(1, 8);
    let mut partials = Vec::new();
    if rows.len() < 2_000 || threads <= 1 {
        partials.push(cpu_aggs_partial(rows));
    } else {
        let chunk_len = rows.len().div_ceil(threads);
        thread::scope(|scope| {
            let mut handles = Vec::new();
            for chunk in rows.chunks(chunk_len) {
                handles.push(scope.spawn(move || cpu_aggs_partial(chunk)));
            }
            for handle in handles {
                if let Ok(part) = handle.join() {
                    partials.push(part);
                }
            }
        });
    }

    let mut agg = HashMap::<String, CpuAgg>::new();
    for partial in partials {
        for (key, value) in partial {
            match agg.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let existing = entry.get_mut();
                    existing.total_weight += value.total_weight;
                    existing.sample_count += value.sample_count;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(value);
                }
            }
        }
    }

    let mut rows = agg.into_values().collect::<Vec<_>>();
    rows.sort_by(|a, b| {
        b.total_weight
            .total_cmp(&a.total_weight)
            .then(b.sample_count.cmp(&a.sample_count))
            .then(a.symbol.cmp(&b.symbol))
    });

    rows
}

fn cpu_aggs_partial(rows: &[IndexedRow]) -> HashMap<String, CpuAgg> {
    let mut agg = HashMap::<String, CpuAgg>::new();
    let mut key = String::with_capacity(128);

    for row in rows {
        let (weight, unit) = row_cpu_weight(row);
        if weight <= 0.0 {
            continue;
        }
        let symbols = cpu_symbols_for_row(row);
        if symbols.is_empty() {
            continue;
        }
        let thread = row.thread_hint.as_deref().unwrap_or("");
        for symbol in symbols {
            key.clear();
            key.push_str(&symbol);
            key.push('|');
            key.push_str(thread);
            if let Some(entry) = agg.get_mut(key.as_str()) {
                entry.total_weight += weight;
                entry.sample_count += 1;
                continue;
            }
            agg.insert(
                key.clone(),
                CpuAgg {
                    symbol,
                    module: row.module_hint.clone(),
                    thread: row.thread_hint.clone(),
                    total_weight: weight,
                    unit,
                    sample_count: 1,
                    first_evidence: row.evidence_id.clone(),
                    first_schema: row.schema_name.clone(),
                    first_excerpt: row.flat_text.clone(),
                },
            );
        }
    }
    agg
}

fn is_low_signal_symbol(symbol: &str) -> bool {
    let lower = symbol.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "running" | "blocked" | "waiting" | "runnable" | "unknown" | "corenlp"
    ) || is_token_noise_symbol(symbol)
        || lower.contains("mach_msg")
        || lower.contains("semaphore_wait")
        || lower.starts_with("0x")
}

fn row_cpu_weight(row: &IndexedRow) -> (f64, &'static str) {
    if let Some(ms) = row.time_ms_hint {
        return (ms, "ms");
    }
    if let Some(cycles) = cycle_weight_hint(&row.flat_text) {
        return (cycles, "cy");
    }
    (1.0, "sample")
}

fn cycle_weight_hint(text: &str) -> Option<f64> {
    static WITH_UNIT: OnceLock<Regex> = OnceLock::new();
    let with_unit = WITH_UNIT
        .get_or_init(|| Regex::new(r"(?i)\bcycle-weight=(\d+(?:\.\d+)?)\s*([kmg])\b").unwrap());
    if let Some(cap) = with_unit.captures(text) {
        let value = cap.get(1)?.as_str().parse::<f64>().ok()?;
        let multiplier = match &cap.get(2)?.as_str().to_ascii_lowercase()[..] {
            "k" => 1_000.0,
            "m" => 1_000_000.0,
            "g" => 1_000_000_000.0,
            _ => 1.0,
        };
        return Some(value * multiplier);
    }

    static RAW: OnceLock<Regex> = OnceLock::new();
    let raw = RAW.get_or_init(|| Regex::new(r"\bcycle-weight=(\d{2,})\b").unwrap());
    raw.captures(text)
        .and_then(|cap| cap.get(1)?.as_str().parse::<f64>().ok())
}

fn format_cpu_weight(value: f64, unit: &str) -> String {
    match unit {
        "ms" => format!("{value:.0}ms"),
        "cy" if value >= 1_000_000_000.0 => format!("{:.1}Gcy", value / 1_000_000_000.0),
        "cy" if value >= 1_000_000.0 => format!("{:.1}Mcy", value / 1_000_000.0),
        "cy" if value >= 1_000.0 => format!("{:.1}Kcy", value / 1_000.0),
        "cy" => format!("{value:.0}cy"),
        "sample" => format!("{value:.0}samp"),
        _ => format!("{value:.0}{unit}"),
    }
}

fn high_cpu_threshold(unit: &str) -> f64 {
    match unit {
        "ms" => 1000.0,
        "cy" => 1_000_000_000.0,
        _ => 1000.0,
    }
}

fn medium_cpu_threshold(unit: &str) -> f64 {
    match unit {
        "ms" => 100.0,
        "cy" => 100_000_000.0,
        _ => 100.0,
    }
}

fn cpu_symbols_for_row(row: &IndexedRow) -> Vec<String> {
    let frames = stack_frame_candidates(&row.flat_text);
    let process_key = process_hint(&row.flat_text).and_then(|process| {
        process
            .split_whitespace()
            .next()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(ToString::to_string)
    });
    let mut candidates = Vec::new();
    if let Some(process_key) = process_key.as_deref() {
        for (symbol, binary) in &frames {
            if binary.as_deref() == Some(process_key) {
                candidates.push(symbol.clone());
            }
        }
    }
    if frames.is_empty() {
        candidates.extend(symbols_from_text(&row.flat_text));
    } else {
        candidates.extend(frames.iter().map(|(symbol, _)| symbol.clone()));
    }
    if let Some(symbol) = &row.symbol_hint {
        candidates.insert(0, normalize_swift_symbol(symbol));
    }

    let mut seen = BTreeSet::new();
    let mut preferred = Vec::new();
    let mut fallback = Vec::new();
    for symbol in candidates {
        let symbol = normalize_swift_symbol(&html_unescape(&symbol));
        if !plausible_symbol(&symbol)
            || is_low_signal_symbol(&symbol)
            || !seen.insert(symbol.clone())
        {
            continue;
        }
        if is_rca_relevant_symbol(&symbol, &row.flat_text) {
            preferred.push(symbol);
        } else if !is_system_text(&symbol) {
            fallback.push(symbol);
        }
    }

    if preferred.is_empty() {
        fallback.truncate(2);
        fallback
    } else {
        preferred.truncate(6);
        preferred
    }
}

fn next_non_frame_attr_offset(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut scan = 1usize;
    while scan + 3 < bytes.len() {
        let off = memchr::memchr3(b' ', b'\t', b'\n', &bytes[scan..])?;
        let idx = scan + off;
        if idx + 3 >= bytes.len() {
            return None;
        }
        let mut key_end = idx + 1;
        while key_end < bytes.len()
            && (bytes[key_end].is_ascii_alphanumeric()
                || bytes[key_end] == b'-'
                || bytes[key_end] == b'_')
        {
            key_end += 1;
        }
        if key_end > idx + 1
            && key_end < bytes.len()
            && bytes[key_end] == b'='
            && &bytes[idx + 1..key_end] != b"frame"
        {
            return Some(idx);
        }
        scan = idx + 1;
    }
    None
}

fn stack_frame_candidates(text: &str) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    for key in ["stack=", "backtrace="] {
        let Some(pos) = text.find(key) else {
            continue;
        };
        let after = &text[pos + key.len()..];
        let end = next_non_frame_attr_offset(after).unwrap_or(after.len());
        let frames_text = &after[..end];
        let split_frames: Vec<&str> = if frames_text.contains(" frame=") {
            frames_text
                .split(" frame=")
                .map(|frame| frame.strip_prefix("frame=").unwrap_or(frame))
                .collect()
        } else {
            frames_text.split(" < ").collect()
        };
        for frame in split_frames {
            let frame = frame.trim();
            let (frame, binary) = if frame.ends_with(']') {
                frame
                    .rfind(" [")
                    .map(|pos| {
                        (
                            frame[..pos].trim(),
                            Some(frame[pos + 2..frame.len() - 1].trim().to_string()),
                        )
                    })
                    .unwrap_or((frame, None))
            } else {
                (frame, None)
            };
            let frame = frame
                .find("@0x")
                .map(|pos| frame[..pos].trim())
                .unwrap_or(frame);
            if !frame.is_empty() {
                out.push((clean_token(frame), binary));
            }
        }
    }
    out
}

fn symbols_from_text(text: &str) -> Vec<String> {
    let mut out = stack_frame_candidates(text)
        .into_iter()
        .map(|(symbol, _)| symbol)
        .collect::<Vec<_>>();

    let mut rest = text;
    while let Some(pos) = rest.find("name=") {
        let after = &rest[pos + "name=".len()..];
        let end = next_attr_offset(after).unwrap_or(after.len()).min(260);
        let value = clean_token(&after[..end]);
        if !value.is_empty() {
            out.push(value);
        }
        if end >= after.len() {
            break;
        }
        rest = &after[end..];
    }
    out
}

fn next_attr_offset(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut idx = 1usize;
    while idx + 3 < bytes.len() {
        if bytes[idx].is_ascii_whitespace() {
            let mut key_end = idx + 1;
            while key_end < bytes.len()
                && (bytes[key_end].is_ascii_alphanumeric()
                    || bytes[key_end] == b'-'
                    || bytes[key_end] == b'_')
            {
                key_end += 1;
            }
            if key_end > idx + 1 && key_end < bytes.len() && bytes[key_end] == b'=' {
                return Some(idx);
            }
        }
        idx += 1;
    }
    None
}

const RCA_ML_TOKENS: &[&str] = &[
    "embedding",
    "vector",
    "encode",
    "encoder",
    "tokenizer",
    "nlp",
    "mlmodel",
    "coreml",
    "corenlp",
    "inference",
];

const RCA_ML_SIGNAL_TOKENS: &[&str] = &[
    "embedding",
    "vector",
    "encode",
    "encoder",
    "tokenizer",
    "mlmodel",
    "coreml",
    "inference",
];

const RCA_SEARCH_TOKENS: &[&str] = &["search", "index", "backfill", "migration"];

const RCA_UI_TOKENS: &[&str] = &[
    "swiftui",
    "uikit",
    "appkit",
    "layout",
    "render",
    "coreanimation",
    "displaylink",
    "animation",
];

const RCA_DATA_IO_TOKENS: &[&str] = &["sqlite", "fts", "database", "coredata", "disk", "cache"];

const RCA_SIGNAL_GROUPS: &[(&str, &[&str], usize)] = &[
    ("P1 main_ui_render", RCA_UI_TOKENS, 1),
    ("P1 main_data_io", RCA_DATA_IO_TOKENS, 1),
    ("P1 main_ml_media", RCA_ML_SIGNAL_TOKENS, 1),
    ("P1 main_search_index", RCA_SEARCH_TOKENS, 1),
];

fn is_rca_relevant_symbol(symbol: &str, _text: &str) -> bool {
    let lower = symbol.to_ascii_lowercase();
    contains_any(&lower, RCA_ML_TOKENS) || contains_any(&lower, RCA_SEARCH_TOKENS)
}

fn html_unescape(value: &str) -> String {
    value
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
        .replace("&quot;", "\"")
}

fn compact_cpu_line(agg: &CpuAgg, repo: Option<&Path>, force_main: bool) -> Result<String> {
    let thread = if force_main {
        "main".to_string()
    } else {
        short_thread(agg.thread.as_deref(), &agg.first_excerpt)
    };
    let mut line = format!(
        "{} {} {} ev={}",
        format_cpu_weight(agg.total_weight, agg.unit),
        thread,
        short_symbol(&agg.symbol, 86),
        agg.first_evidence
    );
    if let Some(src) = source_hint_for_symbol(repo, &agg.symbol)? {
        line.push_str(" src=");
        line.push_str(&src);
    }
    Ok(output::truncate_chars(&line, 260))
}

fn rca_lines(
    aggs: &[CpuAgg],
    rows: &[IndexedRow],
    repo: Option<&Path>,
    target: Option<&str>,
) -> Result<Vec<String>> {
    if aggs.is_empty() {
        return Ok(vec![
            "no_cpu_rows: CPU/time-profile rows not indexed; run inspect or try diagnostics/hangs"
                .to_string(),
        ]);
    }

    let mut out = Vec::new();
    push_rca_signal(&mut out, aggs, repo, target, "P0 main_app", &[], 2)?;
    for (label, tokens, max_matches) in RCA_SIGNAL_GROUPS {
        push_rca_signal(&mut out, aggs, repo, target, label, tokens, *max_matches)?;
    }

    if let Some(main) = aggs
        .iter()
        .find(|agg| is_main_thread(agg.thread.as_deref(), &agg.first_excerpt))
        .filter(|agg| !out.iter().any(|line| line.contains(&agg.first_evidence)))
    {
        let src = source_hint_for_symbol(repo, &main.symbol)?
            .map(|src| format!(" src={src}"))
            .unwrap_or_default();
        out.push(output::truncate_chars(
            &format!(
                "P0 main_cpu {} {} ev={}{}",
                format_cpu_weight(main.total_weight, main.unit),
                short_symbol(&main.symbol, 120),
                main.first_evidence,
                src
            ),
            240,
        ));
    }

    if let Some(actor) = aggs.iter().find(|agg| {
        is_main_thread(agg.thread.as_deref(), &agg.first_excerpt)
            && swift_async_actor_signal(&format!("{} {}", agg.symbol, agg.first_excerpt)).is_some()
    }) {
        out.push(output::truncate_chars(
            &format!(
                "P1 actor_async_main signal={} {} ev={}",
                swift_async_actor_signal(&format!("{} {}", actor.symbol, actor.first_excerpt))
                    .unwrap_or("swift"),
                short_symbol(&actor.symbol, 120),
                actor.first_evidence
            ),
            220,
        ));
    }

    if out.is_empty() {
        let top = &aggs[0];
        out.push(output::truncate_chars(
            &format!(
                "P1 top_cpu {} {} th={} ev={}",
                format_cpu_weight(top.total_weight, top.unit),
                short_symbol(&top.symbol, 120),
                short_thread(top.thread.as_deref(), &top.first_excerpt),
                top.first_evidence
            ),
            220,
        ));
    }

    if rows
        .iter()
        .any(|row| row.flat_text.to_ascii_lowercase().contains("mainactor"))
    {
        out.push(
            "hint: MainActor appears in CPU rows; verify isolation boundary before moving work"
                .to_string(),
        );
    }

    out.truncate(4);
    Ok(out)
}

fn push_rca_signal(
    out: &mut Vec<String>,
    aggs: &[CpuAgg],
    repo: Option<&Path>,
    target: Option<&str>,
    label: &str,
    tokens: &[&str],
    max_matches: usize,
) -> Result<()> {
    let mut pushed = 0usize;
    let mut matches = aggs
        .iter()
        .filter(|agg| {
            let text = rca_signal_text(agg);
            is_main_thread(agg.thread.as_deref(), &agg.first_excerpt)
                && has_app_context(agg, target)
                && is_heavy_cpu_signal(agg)
                && if tokens.is_empty() {
                    has_app_symbol_frame(agg)
                } else {
                    contains_any(&text, tokens)
                }
        })
        .collect::<Vec<_>>();
    matches.sort_by(|a, b| {
        rca_candidate_score(b, tokens)
            .total_cmp(&rca_candidate_score(a, tokens))
            .then(b.total_weight.total_cmp(&a.total_weight))
            .then(b.sample_count.cmp(&a.sample_count))
    });

    for agg in matches {
        if pushed >= max_matches.max(1) || out.len() >= 4 {
            break;
        }
        if out.iter().any(|line| line.contains(&agg.first_evidence)) {
            continue;
        }
        let src = source_hint_for_agg(repo, agg)?
            .map(|src| format!(" src={src}"))
            .unwrap_or_default();
        out.push(output::truncate_chars(
            &format!(
                "{} {} ev={} {}{}",
                label,
                format_cpu_weight(agg.total_weight, agg.unit),
                agg.first_evidence,
                compact_symbol_chain(&agg.first_excerpt, &agg.symbol),
                src
            ),
            260,
        ));
        pushed += 1;
    }
    Ok(())
}

fn rca_signal_text(agg: &CpuAgg) -> String {
    let mut parts = vec![symbol_token_text(&agg.symbol)];
    parts.extend(
        symbols_from_text(&agg.first_excerpt)
            .into_iter()
            .map(|symbol| symbol_token_text(&symbol)),
    );
    parts.join(" ").to_ascii_lowercase()
}

fn symbol_token_text(symbol: &str) -> String {
    let normalized = normalize_swift_symbol(&html_unescape(symbol));
    if is_token_noise_symbol(&normalized) {
        return String::new();
    }
    normalized
        .split('(')
        .next()
        .unwrap_or(&normalized)
        .to_string()
}

fn rca_candidate_score(agg: &CpuAgg, tokens: &[&str]) -> f64 {
    let mut score = normalized_cpu_weight(agg);
    if is_app_frame_symbol(&agg.symbol) {
        score += 2_000_000_000_000.0;
    } else if has_app_symbol_frame(agg) {
        score += 1_000_000_000_000.0;
    }
    if contains_any(&symbol_token_text(&agg.symbol).to_ascii_lowercase(), tokens) {
        score += 100_000_000_000.0;
    }
    score
}

fn normalized_cpu_weight(agg: &CpuAgg) -> f64 {
    match agg.unit {
        "ms" => agg.total_weight * 1_000_000.0,
        "cy" => agg.total_weight,
        _ => agg.sample_count as f64,
    }
}

fn has_app_symbol_frame(agg: &CpuAgg) -> bool {
    is_app_frame_symbol(&agg.symbol)
        || symbols_from_text(&agg.first_excerpt)
            .iter()
            .any(|symbol| is_app_frame_symbol(symbol))
}

fn is_app_frame_symbol(symbol: &str) -> bool {
    let normalized = normalize_swift_symbol(&html_unescape(symbol));
    let lower = normalized.to_ascii_lowercase();
    source_function_name(&normalized).is_some()
        && !is_token_noise_symbol(&normalized)
        && !normalized.contains("::")
        && !lower.starts_with("-[")
        && !is_system_text(&normalized)
        && !contains_any(
            &lower,
            &[
                "ag::",
                "bnns",
                "ca::",
                "cf",
                "corefoundation",
                "corenlp",
                "displaylist.",
                "foundation",
                "nlembedding",
                "objc_msgsend",
                "quartzcore",
                "sqlite3",
                "swift::",
                "swiftui",
            ],
        )
}

fn is_token_noise_symbol(symbol: &str) -> bool {
    let lower = symbol.to_ascii_lowercase();
    lower == "vector"
        || lower.starts_with("vector[abi")
        || lower.contains("std::vector")
        || lower.contains("std::__1::vector")
        || lower.contains("std::__1::basic_string")
}

fn is_heavy_cpu_signal(agg: &CpuAgg) -> bool {
    agg.total_weight >= rca_cpu_threshold(agg.unit)
}

fn rca_cpu_threshold(unit: &str) -> f64 {
    match unit {
        "ms" => 50.0,
        "cy" => 1_000_000.0,
        _ => 2.0,
    }
}

fn has_app_context(agg: &CpuAgg, target: Option<&str>) -> bool {
    let text = format!(
        "{} {} {}",
        agg.module.as_deref().unwrap_or(""),
        agg.thread.as_deref().unwrap_or(""),
        agg.first_excerpt
    );
    let lower = text.to_ascii_lowercase();
    if let Some(target) = target.map(str::trim).filter(|target| !target.is_empty()) {
        if lower.contains(&target.to_ascii_lowercase()) {
            return true;
        }
    }
    if agg
        .module
        .as_deref()
        .is_some_and(|module| !module.trim().is_empty() && !is_system_text(module))
    {
        return true;
    }
    process_hint(&agg.first_excerpt)
        .map(|process| {
            let process = process.to_ascii_lowercase();
            !process.trim().is_empty()
                && !contains_any(
                    &process,
                    &["kernel_task", "xctrace", "instruments", "com.apple."],
                )
        })
        .unwrap_or(false)
}

fn cpu_mix_line(rows: &[IndexedRow]) -> String {
    let mut total_weight = 0.0;
    let mut main_weight = 0.0;
    let mut system_weight = 0.0;
    let mut swift_weight = 0.0;
    let mut unit = "cy";

    for row in rows {
        let (weight, row_unit) = row_cpu_weight(row);
        if weight <= 0.0 {
            continue;
        }
        unit = row_unit;
        total_weight += weight;
        if is_main_thread(row.thread_hint.as_deref(), &row.flat_text) {
            main_weight += weight;
        }
        if is_system_text(row.symbol_hint.as_deref().unwrap_or("")) {
            system_weight += weight;
        }
        if swift_async_actor_signal(&row.flat_text).is_some() {
            swift_weight += weight;
        }
    }

    if total_weight <= 0.0 {
        return format!("cpu=0 rows={}", rows.len());
    }

    format!(
        "cpu={} main={:.0}% system={:.0}% swift_async={:.0}%",
        format_cpu_weight(total_weight, unit),
        main_weight * 100.0 / total_weight,
        system_weight * 100.0 / total_weight,
        swift_weight * 100.0 / total_weight
    )
}

fn swift_signal_lines(aggs: &[CpuAgg], limit: usize) -> Vec<String> {
    let mut out = Vec::new();
    for agg in aggs {
        let text = format!("{} {}", agg.symbol, agg.first_excerpt);
        if let Some(signal) = swift_async_actor_signal(&text) {
            out.push(output::truncate_chars(
                &format!(
                    "{} {} {} th={} ev={}",
                    signal,
                    short_symbol(&agg.symbol, 96),
                    format_cpu_weight(agg.total_weight, agg.unit),
                    short_thread(agg.thread.as_deref(), &agg.first_excerpt),
                    agg.first_evidence
                ),
                180,
            ));
        }
        if out.len() >= limit {
            break;
        }
    }
    out
}

fn trim_summary_to_budget(output: &mut SummaryOutput, budget: usize, format: OutputFormat) {
    let target = budget.max(320);
    for _ in 0..160 {
        if output::char_len(format, output) <= target {
            break;
        }
        if !compress_findings_step(&mut output.findings) {
            break;
        }
    }
    output.coverage.shown_findings = output.findings.len();
    if output.findings.is_empty() {
        output.next_commands = vec![format!(
            "aitrace inspect {}",
            shell_quote(Path::new(&output.trace))
        )];
    } else {
        output.next_commands = output
            .findings
            .iter()
            .take(3)
            .map(|finding| {
                format!(
                    "aitrace drill {} {} --budget 1000",
                    shell_quote(Path::new(&output.trace)),
                    finding.evidence
                )
            })
            .collect();
    }
}

fn trim_find_to_budget(output: &mut FindOutput, budget: usize, format: OutputFormat) {
    let target = budget.max(320);
    for _ in 0..160 {
        if output::char_len(format, output) <= target {
            break;
        }
        if !compress_findings_step(&mut output.matches) {
            break;
        }
    }
    output.next_commands.truncate(output.matches.len().min(1));
}

fn compress_findings_step(findings: &mut Vec<Finding>) -> bool {
    if shrink_longest_excerpt(findings, 64) {
        return true;
    }
    if shrink_longest_title(findings, 72) {
        return true;
    }
    if shrink_longest_excerpt(findings, 40) {
        return true;
    }
    if findings.len() > 1 {
        findings.pop();
        return true;
    }
    shrink_longest_excerpt(findings, 24)
}

fn shrink_longest_excerpt(findings: &mut [Finding], target: usize) -> bool {
    let Some((index, len)) = findings
        .iter()
        .enumerate()
        .map(|(index, finding)| (index, finding.excerpt.chars().count()))
        .max_by_key(|(_, len)| *len)
    else {
        return false;
    };
    if len <= target {
        return false;
    }
    findings[index].excerpt = output::truncate_chars(&findings[index].excerpt, target);
    true
}

fn shrink_longest_title(findings: &mut [Finding], target: usize) -> bool {
    let Some((index, len)) = findings
        .iter()
        .enumerate()
        .map(|(index, finding)| (index, finding.title.chars().count()))
        .max_by_key(|(_, len)| *len)
    else {
        return false;
    };
    if len <= target {
        return false;
    }
    findings[index].title = output::truncate_chars(&findings[index].title, target);
    true
}

fn trim_drill_to_budget(output: &mut DrillOutput, budget: usize, format: OutputFormat) {
    let target = budget.max(320);
    for _ in 0..160 {
        if output::char_len(format, output) <= target {
            break;
        }
        if output.nearby_evidence.len() > 1 {
            remove_farthest_nearby_row(output);
            continue;
        }
        if output
            .focus
            .as_ref()
            .is_some_and(|focus| focus.excerpt.chars().count() > 64)
        {
            if let Some(focus) = output.focus.as_mut() {
                focus.excerpt = output::truncate_chars(&focus.excerpt, 64);
            }
            continue;
        }
        if output.interpretation_hints.len() > 1 {
            output.interpretation_hints.pop();
            continue;
        }
        break;
    }
}

fn remove_farthest_nearby_row(output: &mut DrillOutput) {
    let center = output
        .focus
        .as_ref()
        .and_then(|focus| row_index_from_evidence(&focus.evidence))
        .or_else(|| row_index_from_evidence(&output.resolved_evidence));
    let remove_at = if let Some(center) = center {
        output
            .nearby_evidence
            .iter()
            .enumerate()
            .max_by_key(|(_, row)| row.row_index.abs_diff(center))
            .map(|(index, _)| index)
    } else {
        output.nearby_evidence.len().checked_sub(1)
    };
    if let Some(index) = remove_at {
        output.nearby_evidence.remove(index);
    }
}

fn extract_xml_row(xml: &str, wanted_row_index: usize) -> Option<String> {
    let bytes = xml.as_bytes();
    let mut search_from = 0usize;
    let mut row_index = 0usize;
    while search_from + 4 < bytes.len() {
        let start = xml[search_from..]
            .find("<row")
            .map(|pos| search_from + pos)?;
        let after = bytes.get(start + 4).copied()?;
        if after != b'>' && after != b'/' && !after.is_ascii_whitespace() {
            search_from = start + 4;
            continue;
        }
        row_index += 1;
        let open_end = xml[start..].find('>').map(|pos| start + pos)?;
        let end = if xml[..open_end].ends_with('/') {
            open_end + 1
        } else {
            xml[open_end..]
                .find("</row>")
                .map(|pos| open_end + pos + "</row>".len())?
        };
        if row_index == wanted_row_index {
            return Some(xml[start..end].to_string());
        }
        search_from = end;
    }
    None
}

fn resolve_xml_row_refs(xml: &str, wanted_row_index: usize) -> Option<String> {
    let root = parse_xml_forest(xml)?;
    let mut refs = HashMap::new();
    collect_xml_refs(&root, &mut refs);
    let mut row_index = 0usize;
    let row = find_xml_row(&root, wanted_row_index, &mut row_index)?;
    let mut emitted = HashSet::new();
    Some(serialize_xml_node_resolved(&row, &refs, &mut emitted, 0))
}

fn parse_xml_forest(xml: &str) -> Option<XmlNode> {
    let mut reader = Reader::from_reader(Cursor::new(xml.as_bytes()));
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut root = XmlNode {
        name: "#root".to_string(),
        attrs: Vec::new(),
        text: String::new(),
        children: Vec::new(),
    };
    let mut stack = Vec::<XmlNode>::new();

    loop {
        match reader.read_event_into(&mut buf).ok()? {
            Event::Start(e) => stack.push(XmlNode::new(&e)),
            Event::Empty(e) => {
                let node = XmlNode::new(&e);
                if let Some(parent) = stack.last_mut() {
                    parent.children.push(node);
                } else {
                    root.children.push(node);
                }
            }
            Event::Text(e) => {
                if let Some(node) = stack.last_mut() {
                    let raw = String::from_utf8_lossy(e.as_ref());
                    let text = quick_xml::escape::unescape(&raw)
                        .map(|text| text.into_owned())
                        .unwrap_or_else(|_| raw.into_owned());
                    node.push_text(text.trim());
                }
            }
            Event::GeneralRef(e) => {
                if let Some(node) = stack.last_mut() {
                    node.push_text(&resolve_xml_ref(&e));
                }
            }
            Event::CData(e) => {
                if let Some(node) = stack.last_mut() {
                    node.push_text(String::from_utf8_lossy(e.as_ref()).trim());
                }
            }
            Event::End(_) => {
                if let Some(node) = stack.pop() {
                    if let Some(parent) = stack.last_mut() {
                        parent.children.push(node);
                    } else {
                        root.children.push(node);
                    }
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }
    Some(root)
}

fn collect_xml_refs<'a>(node: &'a XmlNode, refs: &mut HashMap<String, &'a XmlNode>) {
    if let Some(id) = node.attr("id") {
        refs.insert(id.to_string(), node);
    }
    for child in &node.children {
        collect_xml_refs(child, refs);
    }
}

fn find_xml_row(node: &XmlNode, wanted: usize, index: &mut usize) -> Option<XmlNode> {
    if node.name == "row" {
        *index += 1;
        if *index == wanted {
            return Some(node.clone());
        }
    }
    for child in &node.children {
        if let Some(row) = find_xml_row(child, wanted, index) {
            return Some(row);
        }
    }
    None
}

fn serialize_xml_node_resolved(
    node: &XmlNode,
    refs: &HashMap<String, &XmlNode>,
    emitted: &mut HashSet<String>,
    depth: usize,
) -> String {
    if depth > 24 {
        return String::new();
    }
    let ref_id = node.attr("ref");
    let resolved = ref_id.and_then(|id| refs.get(id).copied()).unwrap_or(node);
    if let Some(id) = resolved.attr("id") {
        if ref_id.is_some() && emitted.contains(id) {
            return format!("<{} ref=\"{}\"/>", resolved.name, escape_xml_attr(id));
        }
        emitted.insert(id.to_string());
    }
    let mut out = format!("<{}", resolved.name);
    for (key, value) in &resolved.attrs {
        if key == "ref" {
            continue;
        }
        out.push_str(&format!(" {}=\"{}\"", key, escape_xml_attr(value)));
    }
    let children = resolved
        .children
        .iter()
        .map(|child| serialize_xml_node_resolved(child, refs, emitted, depth + 1))
        .collect::<String>();
    let text = escape_xml_text(resolved.text.trim());
    if children.is_empty() && text.is_empty() {
        out.push_str("/>");
    } else {
        out.push('>');
        out.push_str(&text);
        out.push_str(&children);
        out.push_str(&format!("</{}>", resolved.name));
    }
    out
}

fn escape_xml_text(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn escape_xml_attr(value: &str) -> String {
    escape_xml_text(value).replace('"', "&quot;")
}

fn row_index_from_evidence(evidence: &str) -> Option<usize> {
    evidence.rsplit(':').next()?.parse().ok()
}

fn trim_raw_to_budget(output: &mut RawOutput, budget: usize, format: OutputFormat) {
    let target = budget.max(320);
    for _ in 0..80 {
        if output::char_len(format, output) <= target {
            break;
        }
        if !output.nearby.is_empty() {
            output.nearby.pop();
            continue;
        }
        let len = output.text.chars().count();
        if len > 64 {
            let next = (len * 3 / 4).max(64);
            output.text = output::truncate_chars(&output.text, next);
            continue;
        }
        break;
    }
}

fn trim_diagnose_to_budget(output: &mut DiagnoseOutput, budget: usize, format: OutputFormat) {
    let floor = budget.max(320);
    while output::char_len(format, output) > floor {
        if output.top.len() > 2 {
            output.top.pop();
        } else if output.main.len() > 2 {
            output.main.pop();
        } else if output.swift.len() > 1 {
            output.swift.pop();
        } else if output.top.len() > 1 {
            output.top.pop();
        } else if output.main.len() > 1 {
            output.main.pop();
        } else if output.rca.len() > 3 {
            output.rca.pop();
        } else {
            break;
        }
    }
}

fn dedupe_lines_by_evidence(lines: &mut Vec<String>) {
    let mut seen = BTreeSet::new();
    lines.retain(|line| {
        evidence_from_line(line)
            .map(|evidence| seen.insert(evidence))
            .unwrap_or(true)
    });
}

fn evidence_from_line(line: &str) -> Option<String> {
    let start = line.find("ev=")? + "ev=".len();
    let end = line[start..]
        .find(char::is_whitespace)
        .map(|offset| start + offset)
        .unwrap_or(line.len());
    Some(line[start..end].to_string())
}

fn finding_from_row(
    preset: Preset,
    _trace: &Path,
    row: &IndexedRow,
    index: usize,
    excerpt_budget: usize,
) -> Finding {
    let title = if preset == Preset::Cpu {
        let chain = compact_symbol_chain(
            &row.flat_text,
            row.symbol_hint.as_deref().unwrap_or(&row.schema_name),
        );
        if chain.is_empty() {
            row.symbol_hint
                .clone()
                .or_else(|| row.module_hint.clone())
                .unwrap_or_else(|| format!("{} row {}", row.schema_name, row.row_index))
        } else {
            chain
        }
    } else {
        row.symbol_hint
            .clone()
            .or_else(|| row.module_hint.clone())
            .unwrap_or_else(|| format!("{} row {}", row.schema_name, row.row_index))
    };
    let (score, unit) = if preset == Preset::Cpu {
        row_cpu_weight(row)
    } else {
        (row.score, "score")
    };
    let excerpt = match preset {
        Preset::Animation => animation_excerpt(&row.flat_text),
        Preset::Cpu => format!("cpu={} {}", format_cpu_weight(score, unit), row.flat_text),
        Preset::Health | Preset::Diagnostics => health_excerpt(&row.flat_text),
        Preset::Memory => memory_excerpt(&row.flat_text),
        Preset::CpuCounters => counter_excerpt(&row.flat_text),
        Preset::Poi => poi_excerpt(&row.flat_text),
        Preset::ThreadState => thread_state_excerpt(&row.flat_text),
        Preset::Ui => ui_excerpt(&row.flat_text),
        Preset::Oslog => keyed_excerpt(
            &row.flat_text,
            &[
                ("time", "time"),
                ("message-type", "type"),
                ("subsystem", "sub"),
                ("category", "cat"),
                ("message", "msg"),
                ("format-string", "fmt"),
                ("process", "proc"),
            ],
        ),
        Preset::Network => network_excerpt(&row.flat_text),
        Preset::Energy => energy_excerpt(&row.flat_text),
        Preset::File => file_excerpt(&row.flat_text),
        Preset::Gpu => keyed_excerpt(
            &row.flat_text,
            &[
                ("duration", "dur"),
                ("label", "obj"),
                ("name", "name"),
                ("encoder", "enc"),
                ("allocated-size", "mem"),
                ("size-in-bytes", "mem"),
                ("error", "err"),
            ],
        ),
        Preset::Audio => keyed_excerpt(
            &row.flat_text,
            &[
                ("duration", "dur"),
                ("device", "dev"),
                ("stream", "stream"),
                ("jitter", "jitter"),
                ("error", "err"),
                ("load", "load"),
            ],
        ),
        Preset::Concurrency => keyed_excerpt(
            &row.flat_text,
            &[
                ("duration", "dur"),
                ("actor", "actor"),
                ("count", "count"),
                ("tasks", "tasks"),
                ("state", "state"),
            ],
        ),
        Preset::Data => keyed_excerpt(
            &row.flat_text,
            &[
                ("duration", "dur"),
                ("entity", "entity"),
                ("request", "req"),
                ("predicate", "pred"),
                ("count", "count"),
                ("fault", "fault"),
            ],
        ),
        Preset::Ai => keyed_excerpt(
            &row.flat_text,
            &[
                ("duration", "dur"),
                ("model", "model"),
                ("session", "session"),
                ("request", "req"),
                ("tokens", "tokens"),
                ("error", "err"),
            ],
        ),
        Preset::Power => keyed_excerpt(
            &row.flat_text,
            &[
                ("power", "power"),
                ("energy", "energy"),
                ("duration", "dur"),
                ("metric", "metric"),
                ("value", "value"),
            ],
        ),
        Preset::Launch => keyed_excerpt(
            &row.flat_text,
            &[
                ("type", "type"),
                ("duration", "dur"),
                ("library", "lib"),
                ("path", "path"),
                ("phase", "phase"),
                ("activity", "activity"),
            ],
        ),
        _ => row.flat_text.clone(),
    };
    Finding {
        id: format!("{}.hotspot.{}", preset.as_str(), index),
        severity: severity_for_preset(preset, row, score, unit),
        title,
        symbol: row.symbol_hint.clone(),
        module: row.module_hint.clone(),
        thread: row.thread_hint.as_deref().map(compact_thread_display),
        score,
        percent_hint: row.percent_hint,
        time_ms_hint: if preset == Preset::Diagnostics
            && row
                .schema_name
                .eq_ignore_ascii_case("device-thermal-state-intervals")
        {
            None
        } else {
            row.time_ms_hint
        },
        schema: row.schema_name.clone(),
        evidence: row.evidence_id.clone(),
        excerpt: output::truncate_chars(&excerpt, excerpt_budget.max(96)),
        next: String::new(),
    }
}

fn severity(row: &IndexedRow) -> &'static str {
    if row.percent_hint.unwrap_or(0.0) >= 40.0 || row.time_ms_hint.unwrap_or(0.0) >= 1000.0 {
        "high"
    } else if row.percent_hint.unwrap_or(0.0) >= 10.0 || row.time_ms_hint.unwrap_or(0.0) >= 100.0 {
        "medium"
    } else {
        "low"
    }
}

fn severity_for_preset(preset: Preset, row: &IndexedRow, score: f64, unit: &str) -> &'static str {
    match preset {
        Preset::Cpu => {
            if score >= high_cpu_threshold(unit) {
                "high"
            } else if score >= medium_cpu_threshold(unit) {
                "medium"
            } else {
                "low"
            }
        }
        Preset::Animation => {
            if row.time_ms_hint.unwrap_or(0.0) >= 250.0 || score >= 20_000.0 {
                "high"
            } else if row.time_ms_hint.unwrap_or(0.0) >= 33.0 || score >= 2_000.0 {
                "medium"
            } else {
                "low"
            }
        }
        Preset::Memory => {
            let live = numeric_attr(
                &row.flat_text,
                &["persistent-bytes", "resident-size", "dirty-size", "size"],
            )
            .unwrap_or(0.0);
            if live >= 512.0 * 1024.0 * 1024.0 {
                "high"
            } else if live >= 64.0 * 1024.0 * 1024.0 {
                "medium"
            } else {
                "low"
            }
        }
        Preset::Health | Preset::Diagnostics => {
            let text = row.flat_text.to_ascii_lowercase();
            if contains_any(
                &text,
                &["critical", "fatal", "watchdog", "crash", "terminated"],
            ) {
                "high"
            } else if contains_any(&text, &["fault", "error", "hang", "pressure", "serious"])
                || score >= 10_000.0
            {
                "medium"
            } else {
                "low"
            }
        }
        Preset::ThreadState => {
            if row.time_ms_hint.unwrap_or(0.0) >= 1000.0 {
                "high"
            } else if row.time_ms_hint.unwrap_or(0.0) >= 100.0 {
                "medium"
            } else {
                "low"
            }
        }
        Preset::Ui => {
            if row.time_ms_hint.unwrap_or(0.0) >= 250.0 || score >= 12_000.0 {
                "high"
            } else if row.time_ms_hint.unwrap_or(0.0) >= 50.0 || score >= 1_500.0 {
                "medium"
            } else {
                "low"
            }
        }
        Preset::CpuCounters => {
            if score >= 100.0 {
                "high"
            } else if score >= 10.0 {
                "medium"
            } else {
                "low"
            }
        }
        _ => severity(row),
    }
}

fn resolve_finding_id(conn: &Connection, preset: Preset, trace: &Path, id: &str) -> Result<String> {
    let suffix = id
        .rsplit('.')
        .next()
        .and_then(|value| value.parse::<usize>().ok())
        .context("finding ID must look like cpu.hotspot.1 or use ev:... evidence directly")?;
    let target = (preset == Preset::Memory)
        .then(|| cache::get_meta(conn, "target_name").ok().flatten())
        .flatten();
    let findings = findings_for_preset(
        conn,
        trace,
        preset,
        None,
        target.as_deref(),
        None,
        true,
        suffix,
        160,
    )?;
    let finding = findings.get(suffix.saturating_sub(1)).with_context(|| {
        format!(
            "finding not found: {id}; try aitrace summary {}",
            shell_quote(trace)
        )
    })?;
    Ok(finding.evidence.clone())
}

fn interpretation_hints(finding: &Finding) -> Vec<String> {
    let text = format!(
        "{} {} {}",
        finding.title,
        finding.module.as_deref().unwrap_or(""),
        finding.excerpt
    )
    .to_ascii_lowercase();
    let mut hints = Vec::new();
    if text.contains("main") {
        hints.push(
            "main-thread evidence: prioritize synchronous UI/search/IO work on this path"
                .to_string(),
        );
    }
    if text.contains("sqlite") || text.contains("fts") {
        hints.push("SQLite/FTS evidence: check query shape, indexes, row materialization, and debounce/cache behavior".to_string());
    }
    if text.contains("swiftui") || text.contains("layout") || text.contains("render") {
        hints.push("SwiftUI/render evidence: check update fanout, identity churn, animation frequency, and expensive body work".to_string());
    }
    if text.contains("animation") || text.contains("hitch") || text.contains("frame") {
        hints.push("animation evidence: correlate frame hitches with main-thread layout/render and repeated state updates".to_string());
    }
    if text.contains("runloop") || text.contains("uikit") || text.contains("appkit") {
        hints.push("UI event-loop evidence: look for synchronous work blocking input, layout, or display commits".to_string());
    }
    if text.contains("watchdog")
        || text.contains("thermal")
        || text.contains("pressure")
        || text.contains("diagnostic")
    {
        hints.push("health evidence: correlate issue severity with CPU, memory, hangs, and OSLog timestamps".to_string());
    }
    if text.contains("alloc") || text.contains("vm:") || text.contains("imageio") {
        hints.push(
            "memory evidence: inspect retained/transient allocation classes before assuming a leak"
                .to_string(),
        );
    }
    if text.contains("fault") || text.contains("error") {
        hints.push("log evidence: correlate fault/error timestamps with CPU/hang rows before changing code".to_string());
    }
    if hints.is_empty() {
        hints.push("Use raw evidence only if this bounded excerpt is insufficient; avoid exporting or catting full XML in the AI loop".to_string());
    }
    hints
}

fn preset_evidence_code(preset: Preset) -> &'static str {
    match preset {
        Preset::Overview => "o",
        Preset::Animation => "a",
        Preset::Cpu => "c",
        Preset::CpuCounters => "cc",
        Preset::Diagnostics => "d",
        Preset::Energy => "e",
        Preset::Hangs => "h",
        Preset::Health => "hh",
        Preset::Memory => "m",
        Preset::Poi => "p",
        Preset::ThreadState => "ts",
        Preset::Ui => "u",
        Preset::Oslog => "l",
        Preset::File => "f",
        Preset::Network => "n",
        Preset::Gpu => "g",
        Preset::Audio => "au",
        Preset::Power => "pw",
        Preset::Launch => "la",
        Preset::Concurrency => "cy",
        Preset::Data => "da",
        Preset::Ai => "ai",
    }
}

fn preset_from_evidence(evidence: &str) -> Option<Preset> {
    let code = evidence.split(':').next()?;
    Preset::all_index_presets()
        .iter()
        .copied()
        .find(|preset| preset_evidence_code(*preset) == code)
}

fn preset_from_long_name(name: &str) -> Option<Preset> {
    Preset::all_index_presets()
        .iter()
        .copied()
        .find(|preset| preset.as_str() == name)
        .or(match name {
            "overview" => Some(Preset::Overview),
            _ => None,
        })
}

fn table_evidence_id(preset: Preset, schema: &SchemaRef) -> String {
    format!(
        "{}:{}:{}",
        preset_evidence_code(preset),
        schema.run,
        schema.table_index
    )
}

fn row_evidence_id(preset: Preset, schema: &SchemaRef, row_index: usize) -> String {
    format!(
        "{}:{}:{}:{}",
        preset_evidence_code(preset),
        schema.run,
        schema.table_index,
        row_index
    )
}

fn is_evidence_id_input(id: &str) -> bool {
    if id.starts_with("ev:") {
        return true;
    }
    let parts = id.split(':').collect::<Vec<_>>();
    if parts.len() != 3 && parts.len() != 4 {
        return false;
    }
    !parts[0].is_empty()
        && parts[0].bytes().all(|b| b.is_ascii_lowercase())
        && parts[2].bytes().all(|b| b.is_ascii_digit())
        && parts
            .get(3)
            .is_none_or(|row| row.bytes().all(|b| b.is_ascii_digit()))
}

fn normalize_evidence_input(id: &str) -> String {
    let parts = id.split(':').collect::<Vec<_>>();
    if parts.len() != 4 && parts.len() != 5 {
        return id.to_string();
    }
    if parts[0] != "ev" || !parts[2].starts_with("run") || !parts[3].starts_with("table") {
        return id.to_string();
    }
    let Some(preset) = preset_from_long_name(parts[1]) else {
        return id.to_string();
    };
    let run = &parts[2]["run".len()..];
    let table = &parts[3]["table".len()..];
    if run.is_empty() {
        return id.to_string();
    }
    if table.is_empty() || !table.bytes().all(|b| b.is_ascii_digit()) {
        return id.to_string();
    }
    let mut compact = format!("{}:{}:{}", preset_evidence_code(preset), run, table);
    if parts.len() == 5 {
        let Some(row) = parts[4].strip_prefix("row") else {
            return id.to_string();
        };
        if row.is_empty() || !row.bytes().all(|b| b.is_ascii_digit()) {
            return id.to_string();
        }
        compact.push(':');
        compact.push_str(row);
    }
    compact
}

fn validate_trace(trace: &Path) -> Result<()> {
    if !trace.exists() {
        bail!("trace path does not exist: {}", trace.display());
    }
    Ok(())
}

fn default_next_commands(trace: &Path) -> Vec<String> {
    vec![
        format!(
            "aitrace summary {} --preset animation --target <AppName> --run latest --budget 1000",
            shell_quote(trace)
        ),
        format!(
            "aitrace summary {} --preset ui --target <AppName> --run latest --budget 1000",
            shell_quote(trace)
        ),
        format!(
            "aitrace summary {} --preset cpu --target <AppName> --run latest --budget 1200",
            shell_quote(trace)
        ),
        format!(
            "aitrace drill {} <evidence-id> --depth 8 --budget 1000",
            shell_quote(trace)
        ),
        format!(
            "aitrace find {} --symbol <SymbolName> --budget 1200",
            shell_quote(trace)
        ),
    ]
}

fn shell_quote(path: &Path) -> String {
    let s = path.display().to_string();
    if s.chars()
        .all(|c| c.is_ascii_alphanumeric() || "/._-:+".contains(c))
    {
        s
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

fn max_percent(text: &str) -> Option<f64> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*%").unwrap());
    re.captures_iter(text)
        .filter_map(|cap| cap.get(1)?.as_str().parse::<f64>().ok())
        .filter(|v| *v <= 100.0)
        .max_by(|a, b| a.total_cmp(b))
}

fn max_time_ms(text: &str) -> Option<f64> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r"(?ix)
            \b(?:duration(?:-[a-z]+)?|weight|cpu-time|cpu-total|duration-on-core|elapsed|latency|wall-time)
            =
            [^0-9]{0,16}
            (\d+(?:\.\d+)?)\s*(ns|µs|us|ms|s)\b
            ",
        )
        .unwrap()
    });
    re.captures_iter(text)
        .filter_map(|cap| {
            let value = cap.get(1)?.as_str().parse::<f64>().ok()?;
            let unit = cap.get(2)?.as_str().to_ascii_lowercase();
            Some(match unit.as_str() {
                "ns" => value / 1_000_000.0,
                "µs" | "us" => value / 1_000.0,
                "ms" => value,
                "s" => value * 1000.0,
                _ => value,
            })
        })
        .max_by(|a, b| a.total_cmp(b))
}

fn score_row(percent: Option<f64>, time_ms: Option<f64>, row_index: usize) -> f64 {
    let percent_score = percent.unwrap_or(0.0) * 10_000.0;
    let time_score = time_ms.unwrap_or(0.0);
    let stable_tiebreak = 1.0 / (row_index.max(1) as f64);
    percent_score + time_score + stable_tiebreak
}

fn score_row_for_preset(
    preset: Preset,
    schema_name: &str,
    text: &str,
    percent: Option<f64>,
    time_ms: Option<f64>,
    row_index: usize,
) -> f64 {
    let base = score_row(percent, time_ms, row_index);
    match preset {
        Preset::Animation => animation_score(text, percent, time_ms).unwrap_or(base),
        Preset::Memory => memory_score(text).unwrap_or(base),
        Preset::Health | Preset::Diagnostics => {
            health_score(text, percent, time_ms).unwrap_or(base)
        }
        Preset::CpuCounters => counter_score(text).unwrap_or(base),
        Preset::ThreadState => time_ms.unwrap_or(base),
        Preset::Poi => signpost_score(schema_name, text).unwrap_or_else(|| time_ms.unwrap_or(base)),
        Preset::Ui => ui_score(text, percent, time_ms).unwrap_or(base),
        Preset::Network => network_score(text).unwrap_or(base),
        Preset::Energy => energy_score(text).unwrap_or(base),
        Preset::File => file_score(text, time_ms).unwrap_or(base),
        Preset::Gpu => gpu_score(schema_name, text, time_ms).unwrap_or(base),
        Preset::Audio => audio_score(text, time_ms).unwrap_or(base),
        Preset::Concurrency => concurrency_score(text, time_ms).unwrap_or(base),
        Preset::Data => data_score(text, time_ms).unwrap_or(base),
        Preset::Ai => ai_score(text, time_ms).unwrap_or(base),
        Preset::Oslog => oslog_score(text).unwrap_or(base),
        Preset::Power => power_score(text).unwrap_or(base),
        Preset::Launch => launch_score(text, time_ms).unwrap_or(base),
        _ => base,
    }
}

fn symbol_hint_for_preset(preset: Preset, text: &str) -> Option<String> {
    match preset {
        Preset::Animation => animation_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::Energy => process_hint(text).or_else(|| symbol_hint(text)),
        Preset::Health | Preset::Diagnostics => {
            health_title_hint(text).or_else(|| symbol_hint(text))
        }
        Preset::Memory => memory_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::CpuCounters => counter_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::Poi => poi_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::ThreadState => thread_state_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::Ui => ui_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::Network => first_attr(
            text,
            &["process", "description", "remote-address", "interface"],
        )
        .or_else(|| symbol_hint(text)),
        Preset::File => file_title_hint(text).or_else(|| symbol_hint(text)),
        Preset::Gpu => first_attr(text, &["label", "name", "encoder", "shader", "process"])
            .or_else(|| symbol_hint(text)),
        Preset::Audio => {
            first_attr(text, &["process", "device", "stream", "name"]).or_else(|| symbol_hint(text))
        }
        Preset::Concurrency => {
            first_attr(text, &["tasks", "task", "actor", "process"]).or_else(|| symbol_hint(text))
        }
        Preset::Data => first_attr(text, &["entity", "request", "predicate", "process", "name"])
            .or_else(|| symbol_hint(text)),
        Preset::Ai => first_attr(text, &["model", "session", "request", "process", "name"])
            .or_else(|| symbol_hint(text)),
        Preset::Power => {
            first_attr(text, &["process", "metric", "name"]).or_else(|| symbol_hint(text))
        }
        Preset::Launch => first_attr(
            text,
            &["type", "description", "library", "path", "process", "name"],
        )
        .or_else(|| symbol_hint(text)),
        _ => symbol_hint(text).map(|symbol| normalize_swift_symbol(&symbol)),
    }
}

fn module_hint_for_preset(preset: Preset, text: &str) -> Option<String> {
    match preset {
        Preset::Animation => attr_value(text, "process")
            .or_else(|| attr_value(text, "subsystem"))
            .or_else(|| module_hint(text)),
        Preset::Energy => module_hint(text),
        Preset::Health => process_hint(text)
            .or_else(|| attr_value(text, "process"))
            .or_else(|| module_hint(text)),
        Preset::Memory => byte_total_label(text).or_else(|| module_hint(text)),
        Preset::CpuCounters => attr_value(text, "process").or_else(|| module_hint(text)),
        Preset::Ui => attr_value(text, "process")
            .or_else(|| attr_value(text, "subsystem"))
            .or_else(|| module_hint(text)),
        Preset::Network => first_attr(text, &["interface", "network-protocol", "process"])
            .or_else(|| module_hint(text)),
        Preset::Oslog => attr_value(text, "subsystem").or_else(|| module_hint(text)),
        Preset::File
        | Preset::Gpu
        | Preset::Audio
        | Preset::Concurrency
        | Preset::Data
        | Preset::Ai
        | Preset::Power
        | Preset::Launch => attr_value(text, "process").or_else(|| module_hint(text)),
        _ => module_hint(text),
    }
}

fn attr_value(text: &str, key: &str) -> Option<String> {
    let needle = format!("{key}=");
    let pos = memchr::memmem::find(text.as_bytes(), needle.as_bytes())?;
    let after = &text[pos + needle.len()..];
    let end = next_attr_offset(after).unwrap_or(after.len());
    let value = clean_token(&html_unescape(&after[..end]));
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

fn numeric_attr(text: &str, keys: &[&str]) -> Option<f64> {
    keys.iter().find_map(|key| {
        attr_value(text, key).and_then(|value| {
            value
                .chars()
                .filter(|c| c.is_ascii_digit() || *c == '.')
                .collect::<String>()
                .parse::<f64>()
                .ok()
        })
    })
}

fn first_attr(text: &str, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| attr_value(text, key))
}

fn keyed_excerpt(text: &str, keys: &[(&str, &str)]) -> String {
    let parts = keys
        .iter()
        .filter_map(|(key, short)| attr_value(text, key).map(|value| format!("{short}={value}")))
        .collect::<Vec<_>>();
    if parts.is_empty() {
        text.to_string()
    } else {
        parts.join(" ")
    }
}

fn unit_number(text: &str, key: &str) -> Option<(f64, String)> {
    let value = attr_value(text, key)?;
    let mut number = String::new();
    let mut unit = String::new();
    let mut in_unit = false;
    for ch in value.chars() {
        if !in_unit && (ch.is_ascii_digit() || ch == '.') {
            number.push(ch);
        } else if !ch.is_whitespace() {
            in_unit = true;
            unit.push(ch);
        }
    }
    number.parse::<f64>().ok().map(|number| (number, unit))
}

fn bytes_attr(text: &str, keys: &[&str]) -> Option<f64> {
    keys.iter().find_map(|key| {
        unit_number(text, key).map(|(value, unit)| {
            let lower = unit.to_ascii_lowercase();
            let multiplier = match lower.as_str() {
                "kib" | "kb" => 1_024.0,
                "mib" | "mb" => 1_048_576.0,
                "gib" | "gb" => 1_073_741_824.0,
                "tib" | "tb" => 1_099_511_627_776.0,
                _ => 1.0,
            };
            value * multiplier
        })
    })
}

fn sum_bytes_attr(text: &str, keys: &[&str]) -> f64 {
    keys.iter()
        .filter_map(|key| bytes_attr(text, &[*key]))
        .sum()
}

fn duration_ms_attr(text: &str, keys: &[&str]) -> Option<f64> {
    keys.iter().find_map(|key| {
        unit_number(text, key).map(|(value, unit)| match unit.to_ascii_lowercase().as_str() {
            "ns" => value / 1_000_000.0,
            "µs" | "us" => value / 1_000.0,
            "s" => value * 1_000.0,
            _ => value,
        })
    })
}

fn count_attr(text: &str, keys: &[&str]) -> Option<f64> {
    keys.iter().find_map(|key| numeric_attr(text, &[*key]))
}

fn file_title_hint(text: &str) -> Option<String> {
    for key in ["path", "vnode-path"] {
        if let Some(path) = attr_value(text, key) {
            if path.starts_with('/') {
                return Some(path);
            }
        }
    }
    first_attr(text, &["syscall", "name", "process"])
}

fn file_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    for (key, short) in [
        ("duration", "dur"),
        ("syscall", "op"),
        ("bytes", "bytes"),
        ("size-in-bytes", "bytes"),
        ("description", "what"),
        ("antipattern", "issue"),
    ] {
        if let Some(value) = attr_value(text, key) {
            parts.push(format!("{short}={value}"));
        }
    }
    if let Some(path) = attr_value(text, "path") {
        if path.starts_with('/') {
            parts.push(format!("path={path}"));
        }
    }
    if let Some(fd) = attr_value(text, "fd") {
        parts.push(format!("fd={fd}"));
    }
    if parts.is_empty() {
        text.to_string()
    } else {
        parts.join(" ")
    }
}

fn signpost_score(schema_name: &str, text: &str) -> Option<f64> {
    if schema_name.eq_ignore_ascii_case("OSSignpostIntervals") {
        let duration = unit_number(text, "duration")
            .map(|(value, _)| value)
            .unwrap_or(0.0);
        let named = first_attr(text, &["name", "signpost-name"]).is_some();
        return Some(duration + if named { 10.0 } else { 0.0 });
    }
    None
}

fn oslog_score(text: &str) -> Option<f64> {
    let event = first_attr(text, &["message-type", "event-type"])
        .unwrap_or_default()
        .to_ascii_lowercase();
    let subsystem = attr_value(text, "subsystem").unwrap_or_default();
    let mut score = match event.as_str() {
        "fault" => 1000.0,
        "error" => 700.0,
        "warning" => 300.0,
        "default" | "info" => 10.0,
        _ => 1.0,
    };
    if !subsystem.is_empty() && !subsystem.starts_with("com.apple.") {
        score += 100.0;
    }
    if attr_value(text, "message").is_some() {
        score += 5.0;
    }
    Some(score)
}

fn network_score(text: &str) -> Option<f64> {
    let bytes_in = bytes_attr(text, &["bytes-in", "rx-bytes"]).unwrap_or(0.0);
    let bytes_out = bytes_attr(text, &["bytes-out", "tx-bytes"]).unwrap_or(0.0);
    let packets = count_attr(text, &["packets-in", "rx-packets"]).unwrap_or(0.0)
        + count_attr(text, &["packets-out", "tx-packets"]).unwrap_or(0.0);
    let rtt = duration_ms_attr(
        text,
        &["avg-round-trip", "min-round-trip", "avg-rtt", "min-rtt"],
    )
    .unwrap_or(0.0);
    let has_network_metrics = bytes_attr(text, &["bytes-in", "rx-bytes"]).is_some()
        || bytes_attr(text, &["bytes-out", "tx-bytes"]).is_some()
        || count_attr(text, &["packets-in", "rx-packets"]).is_some();
    if !has_network_metrics {
        None
    } else if bytes_in + bytes_out + packets + rtt == 0.0 {
        Some(0.001)
    } else {
        Some((bytes_in + bytes_out) / 1024.0 + packets + rtt * 20.0)
    }
}

fn energy_score(text: &str) -> Option<f64> {
    let cpu = duration_ms_attr(text, &["cpu-total", "cpu-time", "duration-on-core"]).unwrap_or(0.0);
    let disk_mb = sum_bytes_attr(text, &["disk-bytes-read", "disk-bytes-written"]) / 1_048_576.0;
    let disk_rate_mb = sum_bytes_attr(
        text,
        &[
            "disk-bytes-read-per-second",
            "disk-bytes-written-per-second",
        ],
    ) / 1_048_576.0;
    let wakeups = count_attr(text, &["idle-wakeups", "interrupt-wakeups"]).unwrap_or(0.0);
    let score = cpu * 10.0 + disk_rate_mb * 20.0 + disk_mb * 0.01 + wakeups * 5.0;
    if score == 0.0 {
        None
    } else if attr_value(text, "process").is_none() {
        Some((score / 1000.0).max(0.001))
    } else {
        Some(score)
    }
}

fn file_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration", "latency"])
        .or(time_ms)
        .unwrap_or(0.0);
    let bytes = bytes_attr(
        text,
        &[
            "bytes",
            "size-in-bytes",
            "disk-bytes-read",
            "disk-bytes-written",
        ],
    )
    .unwrap_or(0.0);
    let mut score = duration * 10.0 + bytes / 4096.0;
    let lower = text.to_ascii_lowercase();
    let errno_bad = attr_value(text, "errno")
        .is_some_and(|value| !matches!(value.as_str(), "0" | "0x0" | "No" | "None"));
    let explicit_error = attr_value(text, "error")
        .is_some_and(|value| !matches!(value.as_str(), "0" | "0x0" | "No" | "None"));
    let descriptive_problem = attr_value(text, "type")
        .or_else(|| attr_value(text, "description"))
        .is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            contains_any(&value, &["antipattern", "error", "fault", "slow"])
        });
    if errno_bad || explicit_error {
        score += 2.0;
    }
    if descriptive_problem || lower.contains("antipattern") {
        score += 100.0;
    }
    if text.contains("fd-open-backtrace=") && !text.contains("syscall=") {
        score /= 1000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn gpu_score(schema_name: &str, text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration", "gpu-duration", "execution-duration"])
        .or(time_ms)
        .unwrap_or(0.0);
    let memory = bytes_attr(
        text,
        &["allocated-size", "size-in-bytes", "current-allocated-size"],
    )
    .unwrap_or(0.0)
        / 1_048_576.0;
    let resource_lifetime = schema_name
        .to_ascii_lowercase()
        .contains("resource-allocations")
        || schema_name
            .to_ascii_lowercase()
            .contains("current-allocated-size");
    let mut score = if resource_lifetime {
        memory + duration / 1000.0
    } else {
        duration * 10.0 + memory
    };
    let lower = text.to_ascii_lowercase();
    if !resource_lifetime && contains_any(&lower, &["error", "spill", "stalled", "wait"]) {
        score += 5_000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn audio_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration", "latency", "jitter"])
        .or(time_ms)
        .unwrap_or(0.0);
    let mut score = duration * 20.0;
    let lower = text.to_ascii_lowercase();
    if contains_any(
        &lower,
        &["glitch", "overrun", "underrun", "error", "zero-timestamp"],
    ) {
        score += 10_000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn concurrency_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration"])
        .or(time_ms)
        .unwrap_or(0.0);
    let count = count_attr(text, &["count", "event-count", "task-count"]).unwrap_or(0.0);
    let has_task = attr_value(text, "tasks").is_some() || attr_value(text, "task").is_some();
    let mut score = duration + count * 100.0;
    if has_task {
        score += 500.0;
    } else if count == 0.0 {
        score /= 100.0;
    }
    let lower = text.to_ascii_lowercase();
    if contains_any(&lower, &["blocked", "suspended", "cancelled", "contention"]) {
        score += 2_000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn data_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration"])
        .or(time_ms)
        .unwrap_or(0.0);
    let count = count_attr(text, &["count", "row-count", "fetch-count"]).unwrap_or(0.0);
    let mut score = duration * 20.0 + count;
    if text.to_ascii_lowercase().contains("fault") {
        score += 1_000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn ai_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    let duration = duration_ms_attr(text, &["duration", "latency"])
        .or(time_ms)
        .unwrap_or(0.0);
    let tokens = count_attr(text, &["tokens", "token-count"]).unwrap_or(0.0);
    let mut score = duration * 10.0 + tokens;
    if text.to_ascii_lowercase().contains("error") {
        score += 5_000.0;
    }
    if score == 0.0 {
        None
    } else {
        Some(score)
    }
}

fn power_score(text: &str) -> Option<f64> {
    count_attr(text, &["power", "energy", "value"])
}

fn launch_score(text: &str, time_ms: Option<f64>) -> Option<f64> {
    duration_ms_attr(text, &["duration"]).or(time_ms)
}

fn network_excerpt(text: &str) -> String {
    keyed_excerpt(
        text,
        &[
            ("description", "conn"),
            ("bytes-in", "in"),
            ("rx-bytes", "in"),
            ("bytes-out", "out"),
            ("tx-bytes", "out"),
            ("packets-in", "pin"),
            ("rx-packets", "pin"),
            ("packets-out", "pout"),
            ("tx-packets", "pout"),
            ("avg-round-trip", "rtt"),
            ("avg-rtt", "rtt"),
            ("error", "err"),
        ],
    )
}

fn energy_excerpt(text: &str) -> String {
    keyed_excerpt(
        text,
        &[
            ("start", "t"),
            ("duration", "dur"),
            ("process", "proc"),
            ("cpu-percent", "cpu%"),
            ("cpu-total", "cpu"),
            ("disk-bytes-read-per-second", "diskR/s"),
            ("disk-bytes-written-per-second", "diskW/s"),
            ("disk-bytes-read", "diskR"),
            ("disk-bytes-written", "diskW"),
            ("idle-wakeups", "wake"),
            ("memory", "mem"),
        ],
    )
}

fn memory_score(text: &str) -> Option<f64> {
    let live = bytes_attr(
        text,
        &["persistent-bytes", "resident-size", "dirty-size", "size"],
    )?;
    let total = bytes_attr(text, &["total-bytes", "virtual-size"]).unwrap_or(0.0);
    let transient = bytes_attr(text, &["transient-bytes"]).unwrap_or(0.0);
    Some((live * 10.0 + total * 0.01 + transient * 0.001) / (1024.0 * 1024.0))
}

fn counter_score(text: &str) -> Option<f64> {
    let values = counter_values(text);
    if values.is_empty() {
        None
    } else {
        Some(values.iter().sum::<f64>() / 1_000_000.0)
    }
}

fn counter_values(text: &str) -> Vec<f64> {
    attr_value(text, "uint64-array")
        .unwrap_or_default()
        .split_whitespace()
        .filter_map(|value| {
            let trimmed = value.trim_matches(|c: char| c == ',' || c == '[' || c == ']');
            if let Some(hex) = trimmed.strip_prefix("0x") {
                u64::from_str_radix(hex, 16).ok().map(|v| v as f64)
            } else {
                trimmed.parse::<f64>().ok()
            }
        })
        .collect()
}

fn animation_score(text: &str, percent: Option<f64>, time_ms: Option<f64>) -> Option<f64> {
    let lower = text.to_ascii_lowercase();
    let mut score = time_ms.unwrap_or(0.0) + percent.unwrap_or(0.0) * 100.0;
    if contains_any(&lower, &["hitch", "jank", "dropped", "missed", "stutter"]) {
        score += 10_000.0;
    }
    if contains_any(&lower, &["animation", "core-animation", "cadisplaylink"]) {
        score += 1_000.0;
    }
    if contains_any(
        &lower,
        &["main thread", "main-thread", "com.apple.main-thread"],
    ) {
        score += 500.0;
    }
    for key in [
        "dropped-frame-count",
        "dropped-frames",
        "missed-frame-count",
        "hitch-count",
        "frame-count",
    ] {
        if let Some(value) = numeric_attr(text, &[key]) {
            score += value * 250.0;
        }
    }
    if score > 0.0 {
        Some(score)
    } else {
        None
    }
}

fn health_score(text: &str, percent: Option<f64>, time_ms: Option<f64>) -> Option<f64> {
    let lower = text.to_ascii_lowercase();
    let mut score = if lower.contains("thermal-state=nominal") {
        1.0
    } else {
        time_ms.unwrap_or(0.0) + percent.unwrap_or(0.0) * 100.0
    };
    if contains_any(
        &lower,
        &["critical", "fatal", "watchdog", "crash", "terminated"],
    ) {
        score += 100_000.0;
    }
    if contains_any(
        &lower,
        &["fault", "error", "hang", "stalled", "pressure", "serious"],
    ) {
        score += 10_000.0;
    }
    if contains_any(&lower, &["warning", "issue", "diagnostic", "risk"]) {
        score += 1_000.0;
    }
    for key in ["count", "event-count", "sample-count", "issue-count"] {
        if let Some(value) = numeric_attr(text, &[key]) {
            score += value * 50.0;
        }
    }
    if score > 0.0 {
        Some(score)
    } else {
        None
    }
}

fn ui_score(text: &str, percent: Option<f64>, time_ms: Option<f64>) -> Option<f64> {
    let lower = text.to_ascii_lowercase();
    let mut score = time_ms.unwrap_or(0.0) + percent.unwrap_or(0.0) * 100.0;
    if contains_any(
        &lower,
        &["main thread", "main-thread", "com.apple.main-thread"],
    ) {
        score += 2_000.0;
    }
    if contains_any(
        &lower,
        &["hitch", "hang", "blocked", "stalled", "runloop", "run-loop"],
    ) {
        score += 10_000.0;
    }
    if contains_any(
        &lower,
        &[
            "swiftui", "uikit", "appkit", "layout", "render", "display", "draw", "view", "body",
        ],
    ) {
        score += 1_000.0;
    }
    if score > 0.0 {
        Some(score)
    } else {
        None
    }
}

fn memory_title_hint(text: &str) -> Option<String> {
    attr_value(text, "category")
        .or_else(|| attr_value(text, "responsible-caller"))
        .map(|value| output::truncate_chars(&value, 96))
}

fn animation_title_hint(text: &str) -> Option<String> {
    attr_value(text, "name")
        .or_else(|| attr_value(text, "animation-name"))
        .or_else(|| attr_value(text, "hitch-type"))
        .or_else(|| attr_value(text, "hang-type"))
        .or_else(|| attr_value(text, "event-concept"))
        .or_else(|| attr_value(text, "category"))
        .map(|value| output::truncate_chars(&value, 96))
}

fn health_title_hint(text: &str) -> Option<String> {
    if let Some(state) = attr_value(text, "thermal-state") {
        return Some(format!("thermal {state}"));
    }
    attr_value(text, "issue")
        .or_else(|| attr_value(text, "issue-type"))
        .or_else(|| attr_value(text, "diagnostic"))
        .or_else(|| attr_value(text, "severity"))
        .or_else(|| attr_value(text, "name"))
        .or_else(|| process_hint(text))
        .map(|value| output::truncate_chars(&value, 96))
}

fn counter_title_hint(text: &str) -> Option<String> {
    attr_value(text, "thread")
        .or_else(|| attr_value(text, "process"))
        .map(|value| output::truncate_chars(&value, 96))
}

fn poi_title_hint(text: &str) -> Option<String> {
    attr_value(text, "name")
        .or_else(|| attr_value(text, "category"))
        .or_else(|| attr_value(text, "event-concept"))
        .or_else(|| attr_value(text, "subsystem"))
        .map(|value| output::truncate_chars(&value, 96))
}

fn thread_state_title_hint(text: &str) -> Option<String> {
    let state = thread_state_hint(text)?;
    let thread = thread_hint(text);
    Some(match thread {
        Some(thread) => format!("{} {}", output::truncate_chars(&thread, 48), state),
        None => state,
    })
}

fn ui_title_hint(text: &str) -> Option<String> {
    attr_value(text, "name")
        .or_else(|| attr_value(text, "view"))
        .or_else(|| attr_value(text, "view-name"))
        .or_else(|| attr_value(text, "event-concept"))
        .or_else(|| attr_value(text, "category"))
        .or_else(|| thread_state_title_hint(text))
        .map(|value| output::truncate_chars(&value, 96))
}

fn byte_total_label(text: &str) -> Option<String> {
    numeric_attr(
        text,
        &["persistent-bytes", "resident-size", "dirty-size", "size"],
    )
    .map(|bytes| format!("live {}", format_bytes(bytes)))
}

fn memory_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    if let Some(category) = attr_value(text, "category") {
        parts.push(format!("cat={}", output::truncate_chars(&category, 64)));
    }
    if let Some(bytes) = numeric_attr(text, &["persistent-bytes", "resident-size", "dirty-size"]) {
        parts.push(format!("live={}", format_bytes(bytes)));
    }
    if let Some(bytes) = numeric_attr(text, &["total-bytes", "virtual-size"]) {
        parts.push(format!("total={}", format_bytes(bytes)));
    }
    if let Some(bytes) = numeric_attr(text, &["transient-bytes"]) {
        parts.push(format!("trans={}", format_bytes(bytes)));
    }
    if let Some(count) = numeric_attr(text, &["count-events", "count-total"]) {
        parts.push(format!("n={}", format_count(count)));
    }
    if let Some(count) = numeric_attr(text, &["count-persistent"]) {
        parts.push(format!("live-n={}", format_count(count)));
    }
    if let Some(caller) = attr_value(text, "responsible-caller") {
        parts.push(format!("caller={}", output::truncate_chars(&caller, 72)));
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn animation_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    for key in [
        "start-time",
        "timestamp",
        "time",
        "duration",
        "name",
        "animation-name",
        "category",
        "hitch-type",
        "hang-type",
        "fps",
        "frame-rate",
        "dropped-frame-count",
        "dropped-frames",
        "missed-frame-count",
        "hitch-count",
    ] {
        if let Some(value) = attr_value(text, key) {
            parts.push(format!("{key}={}", output::truncate_chars(&value, 56)));
        }
    }
    if let Some(thread) = thread_hint(text) {
        parts.push(format!("th={}", output::truncate_chars(&thread, 48)));
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn health_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    for key in [
        "severity",
        "issue",
        "issue-type",
        "diagnostic",
        "name",
        "process",
        "responsible-process",
        "thread",
        "duration",
        "thermal-state",
        "memory-pressure",
        "event-count",
    ] {
        if let Some(value) = attr_value(text, key) {
            parts.push(format!("{key}={}", output::truncate_chars(&value, 64)));
        }
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn counter_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    if let Some(time) = attr_value(text, "start-time").or_else(|| attr_value(text, "timestamp")) {
        parts.push(format!("t={time}"));
    }
    if let Some(duration) = attr_value(text, "duration") {
        parts.push(format!("dur={duration}"));
    }
    if let Some(process) = attr_value(text, "process") {
        parts.push(format!("proc={}", output::truncate_chars(&process, 48)));
    }
    if let Some(thread) = attr_value(text, "thread") {
        parts.push(format!("th={}", output::truncate_chars(&thread, 48)));
    }
    let values = counter_values(text)
        .into_iter()
        .take(6)
        .map(format_count)
        .collect::<Vec<_>>();
    if !values.is_empty() {
        parts.push(format!("values=[{}]", values.join(",")));
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn poi_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    for key in [
        "start-time",
        "time",
        "timestamp",
        "duration",
        "subsystem",
        "category",
        "name",
    ] {
        if let Some(value) = attr_value(text, key) {
            parts.push(format!("{key}={}", output::truncate_chars(&value, 56)));
        }
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn thread_state_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    if let Some(start) = attr_value(text, "start-time").or_else(|| attr_value(text, "event-time")) {
        parts.push(format!("t={start}"));
    }
    if let Some(thread) = attr_value(text, "thread") {
        parts.push(format!("th={}", output::truncate_chars(&thread, 56)));
    }
    if let Some(state) = thread_state_hint(text) {
        parts.push(format!("state={state}"));
    }
    if let Some(duration) = attr_value(text, "duration") {
        parts.push(format!("dur={duration}"));
    }
    if let Some(narrative) = attr_value(text, "narrative") {
        parts.push(format!("why={}", output::truncate_chars(&narrative, 72)));
    }
    if parts.is_empty() {
        output::truncate_chars(text, 160)
    } else {
        parts.join(" ")
    }
}

fn ui_excerpt(text: &str) -> String {
    let mut parts = Vec::new();
    for key in [
        "start-time",
        "timestamp",
        "time",
        "duration",
        "name",
        "view",
        "view-name",
        "category",
        "event-concept",
        "subsystem",
        "layout",
        "render",
        "runloop",
    ] {
        if let Some(value) = attr_value(text, key) {
            parts.push(format!("{key}={}", output::truncate_chars(&value, 56)));
        }
    }
    if let Some(thread) = thread_hint(text) {
        parts.push(format!("th={}", output::truncate_chars(&thread, 48)));
    }
    if parts.is_empty() {
        thread_state_excerpt(text)
    } else {
        parts.join(" ")
    }
}

fn thread_state_hint(text: &str) -> Option<String> {
    if let Some(state) = attr_value(text, "thread-state").or_else(|| attr_value(text, "state")) {
        return Some(normalize_thread_state_value(&state));
    }
    let narrative = attr_value(text, "narrative")?;
    let lower = narrative.to_ascii_lowercase();
    if lower.contains("blocked") {
        Some("Blocked".to_string())
    } else if lower.contains("ran") || lower.contains("running") {
        Some("Running".to_string())
    } else if lower.contains("waiting") || lower.starts_with("called ") {
        Some("Waiting".to_string())
    } else if lower.contains("idle") {
        Some("Idle".to_string())
    } else {
        Some(output::truncate_chars(&narrative, 48))
    }
}

fn is_low_signal_thread_state(state: &str) -> bool {
    let lower = state.to_ascii_lowercase();
    lower == "idle" || lower == "context-switch" || lower == "thread-snapshot"
}

fn normalize_thread_state_value(state: &str) -> String {
    let lower = state.to_ascii_lowercase();
    if lower.contains("blocked") {
        "Blocked".to_string()
    } else if lower.contains("running") || lower == "run" || lower == "ran" {
        "Running".to_string()
    } else if lower.contains("waiting")
        || lower.starts_with("will wait")
        || lower.starts_with("called ")
    {
        "Waiting".to_string()
    } else if lower.contains("idle") {
        "Idle".to_string()
    } else {
        output::truncate_chars(state, 48)
    }
}

fn thread_state_sort_score(agg: &ThreadStateAgg) -> f64 {
    let lower = agg.state.to_ascii_lowercase();
    let weight = if lower == "blocked" {
        8.0
    } else if lower == "running" {
        1.0
    } else if lower == "waiting" {
        0.08
    } else {
        0.5
    };
    agg.total_ms * weight + agg.max_ms
}

fn row_matches_target_process(text: &str, target: &str) -> bool {
    let text_lc = text.to_ascii_lowercase();
    let target_lc = target.to_ascii_lowercase();
    let process_patterns = [
        format!("process={target_lc} ("),
        format!("({target_lc}, pid:"),
        format!("thread={target_lc} ("),
    ];
    if process_patterns
        .iter()
        .any(|pattern| text_lc.contains(pattern))
    {
        return true;
    }
    if !target_lc.is_empty()
        && target_lc.chars().all(|c| c.is_ascii_digit())
        && text_lc.contains(&format!("({target_lc})"))
    {
        return true;
    }
    if text_lc.contains("process=") || text_lc.contains(", pid:") {
        return false;
    }
    text_lc.contains(&target_lc)
}

fn format_bytes(bytes: f64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;
    if bytes >= GIB {
        format!("{:.1}GiB", bytes / GIB)
    } else if bytes >= MIB {
        format!("{:.1}MiB", bytes / MIB)
    } else if bytes >= KIB {
        format!("{:.1}KiB", bytes / KIB)
    } else {
        format!("{bytes:.0}B")
    }
}

fn format_count(value: f64) -> String {
    if value >= 1_000_000_000.0 {
        format!("{:.1}B", value / 1_000_000_000.0)
    } else if value >= 1_000_000.0 {
        format!("{:.1}M", value / 1_000_000.0)
    } else if value >= 1_000.0 {
        format!("{:.1}K", value / 1_000.0)
    } else {
        format!("{value:.0}")
    }
}

fn format_ms(ms: f64) -> String {
    if ms >= 1000.0 {
        format!("{:.2}s", ms / 1000.0)
    } else {
        format!("{ms:.0}ms")
    }
}

fn round1(value: f64) -> f64 {
    (value * 10.0).round() / 10.0
}

fn round2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

fn score_for_output(_preset: Preset, score: f64) -> f64 {
    round1(score)
}

fn symbol_hint(text: &str) -> Option<String> {
    static LABELED: OnceLock<Regex> = OnceLock::new();
    let labeled = LABELED.get_or_init(|| {
        Regex::new(r#"(?i)\b(symbol|function|name|label)=?["']?([A-Za-z_.$/@<>\-][A-Za-z0-9_.$:/@<>\-\+\[\]\(\)]+)"#).unwrap()
    });
    for cap in labeled.captures_iter(text) {
        if let Some(value) = cap.get(2).map(|m| clean_token(m.as_str())) {
            if plausible_symbol(&value) {
                return Some(value);
            }
        }
    }

    static TOKEN: OnceLock<Regex> = OnceLock::new();
    let token = TOKEN
        .get_or_init(|| Regex::new(r#"[A-Za-z_][A-Za-z0-9_.$:/@<>\-\+\[\]\(\)]{3,}"#).unwrap());
    let mut best = None::<String>;
    for m in token.find_iter(text) {
        let value = clean_token(m.as_str());
        if plausible_symbol(&value) {
            let replace = best
                .as_ref()
                .map(|current| value.len() > current.len())
                .unwrap_or(true);
            if replace {
                best = Some(value);
            }
        }
    }
    best
}

fn module_hint(text: &str) -> Option<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r#"(?i)\b(module|binary|library|image)=?["']?([A-Za-z0-9_.+\- ]{2,80})"#)
            .unwrap()
    });
    re.captures_iter(text)
        .filter_map(|cap| cap.get(2).map(|m| clean_token(m.as_str())))
        .next()
}

fn labeled_text_value<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let needle = format!("{key}=");
    let pos = text.find(&needle)?;
    let after = &text[pos + needle.len()..];
    let end = next_attr_offset(after).unwrap_or(after.len());
    let value = after[..end].trim();
    if value.is_empty() {
        None
    } else {
        Some(value)
    }
}

fn process_hint(text: &str) -> Option<String> {
    labeled_text_value(text, "process").map(clean_token)
}

fn compact_thread_display(thread: &str) -> String {
    if thread.to_ascii_lowercase().starts_with("main thread") {
        return "main".to_string();
    }
    if let Some(start) = thread.find("(0x") {
        if let Some(end) = thread[start + 1..].find(')') {
            return thread[start + 1..start + 1 + end].to_string();
        }
    }
    output::truncate_chars(thread, 48)
}

fn thread_hint(text: &str) -> Option<String> {
    labeled_text_value(text, "thread")
        .or_else(|| labeled_text_value(text, "queue"))
        .map(clean_token)
}

fn clean_token(token: &str) -> String {
    token
        .trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'' || c == ',' || c == ';')
        .to_string()
}

fn plausible_symbol(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    if value.len() < 4 {
        return false;
    }
    if lower.starts_with("/system/")
        || lower.starts_with("/usr/lib/")
        || lower.starts_with("http")
        || lower.starts_with("schema")
        || lower.starts_with("row")
        || lower.starts_with("table")
    {
        return false;
    }
    value.contains('.')
        || value.contains("::")
        || value.contains('(')
        || value.contains('/')
        || value.chars().any(|c| c.is_ascii_uppercase())
}

fn normalize_swift_symbol(symbol: &str) -> String {
    let mut s = output::one_line(&clean_token(symbol));
    for prefix in [
        "specialized ",
        "merged ",
        "outlined ",
        "partial apply for ",
        "implicit closure #",
    ] {
        if s.to_ascii_lowercase().starts_with(prefix) {
            s = s[prefix.len()..].trim().to_string();
        }
    }

    let lower = s.to_ascii_lowercase();
    if (lower.contains("closure #")
        || lower.contains("thunk for")
        || lower.contains("reabstraction thunk"))
        && lower.contains(" in ")
    {
        if let Some(parent) = s.rsplit(" in ").next() {
            let parent = clean_token(parent);
            if parent.len() >= 4 {
                s = parent;
            }
        }
    }

    s = s
        .replace("function signature specialization <", "specialized <")
        .replace(" with unmangled suffix", "")
        .replace('`', "");
    strip_generic_args(&s)
}

fn symbol_query_matches(row: &IndexedRow, query: &str) -> bool {
    let query_lc = normalize_swift_symbol(query).to_ascii_lowercase();
    let compact_query = compact_symbol_key(&query_lc);
    let symbol = row
        .symbol_hint
        .as_deref()
        .map(normalize_swift_symbol)
        .unwrap_or_default()
        .to_ascii_lowercase();
    let text = row.flat_text.to_ascii_lowercase();
    let normalized_text = normalize_swift_symbol(&row.flat_text).to_ascii_lowercase();
    let compact_symbol = compact_symbol_key(&symbol);
    let compact_text = compact_symbol_key(&normalized_text);

    symbol.contains(&query_lc)
        || text.contains(&query_lc)
        || normalized_text.contains(&query_lc)
        || (!compact_query.is_empty()
            && (compact_symbol.contains(&compact_query) || compact_text.contains(&compact_query)))
}

fn compact_symbol_key(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

fn strip_generic_args(symbol: &str) -> String {
    let mut out = String::new();
    let mut depth = 0usize;
    for c in symbol.chars() {
        match c {
            '<' => {
                if depth == 0 {
                    out.push_str("<_>");
                }
                depth += 1;
            }
            '>' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(c),
            _ => {}
        }
    }
    output::one_line(&out)
}

fn compact_symbol_chain(text: &str, fallback: &str) -> String {
    let mut symbols = symbols_from_text(text)
        .into_iter()
        .map(|symbol| normalize_swift_symbol(&html_unescape(&symbol)))
        .filter(|symbol| plausible_symbol(symbol) && !is_low_signal_symbol(symbol))
        .collect::<Vec<_>>();
    if symbols.is_empty() {
        symbols.push(normalize_swift_symbol(fallback));
    }

    let mut seen = BTreeSet::new();
    symbols.retain(|symbol| seen.insert(compact_symbol_key(symbol)));
    let relevant = symbols
        .iter()
        .filter(|symbol| is_rca_relevant_symbol(symbol, text))
        .cloned()
        .collect::<Vec<_>>();
    if !relevant.is_empty() {
        symbols = relevant;
        symbols.sort_by_key(|symbol| symbol_chain_rank(symbol));
    } else {
        symbols.retain(|symbol| !is_system_text(symbol));
    }
    symbols.truncate(4);
    symbols
        .into_iter()
        .map(|symbol| short_symbol(&symbol, 72))
        .collect::<Vec<_>>()
        .join("<-")
}

fn symbol_chain_rank(symbol: &str) -> u8 {
    if is_app_frame_symbol(symbol) {
        0
    } else if !is_system_text(symbol) {
        1
    } else {
        2
    }
}

fn short_symbol(symbol: &str, budget: usize) -> String {
    output::truncate_chars(&display_symbol(symbol), budget)
}

fn display_symbol(symbol: &str) -> String {
    let normalized = normalize_swift_symbol(symbol);
    let lower = normalized.to_ascii_lowercase();
    if lower.contains("corenlp::contextualwordembedding::fillwordvectors") {
        return "CoreNLP::ContextualWordEmbedding::fillWordVectors".to_string();
    }
    if lower.contains("corenlp::sentenceembedding::fillstringvector") {
        return "CoreNLP::SentenceEmbedding::fillStringVector".to_string();
    }
    if lower.contains("nlembedding") && lower.contains("sentenceembeddingforlanguage") {
        return "NLEmbedding.sentenceEmbeddingForLanguage".to_string();
    }
    normalized
}

fn short_thread(thread: Option<&str>, text: &str) -> String {
    if is_main_thread(thread, text) {
        return "main".to_string();
    }
    thread
        .map(|thread| {
            let name = thread.split(" (").next().unwrap_or(thread).trim();
            let tid = thread
                .split("(0x")
                .nth(1)
                .and_then(|rest| rest.split(')').next())
                .map(str::trim)
                .filter(|tid| !tid.is_empty());
            if let Some(tid) = tid {
                return format!("{}@{}", name.replace(' ', "_"), tid);
            }
            output::truncate_chars(
                &name
                    .replace("com.apple.", "")
                    .replace("Thread ", "T")
                    .replace(' ', "_"),
                36,
            )
        })
        .unwrap_or_else(|| "thread?".to_string())
}

fn is_main_thread(thread: Option<&str>, text: &str) -> bool {
    let joined = format!("{} {}", thread.unwrap_or(""), text).to_ascii_lowercase();
    contains_any(
        &joined,
        &[
            "com.apple.main-thread",
            "dispatchqueue.main",
            "thread=main",
            "queue=main",
        ],
    )
}

fn swift_async_actor_signal(text: &str) -> Option<&'static str> {
    let lower = text.to_ascii_lowercase();
    if lower.contains("mainactor") {
        Some("mainactor")
    } else if lower.contains("swift_task") || lower.contains("async") {
        Some("async")
    } else if lower.contains("partial apply") || lower.contains("closure #") {
        Some("closure")
    } else if lower.contains("thunk") {
        Some("thunk")
    } else if lower.contains("dispatchqueue") || lower.contains("dispatch_async") {
        Some("dispatch")
    } else {
        None
    }
}

fn is_system_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    contains_any(
        &lower,
        &[
            "/system/library/",
            "/usr/lib/",
            "corefoundation",
            "foundation.framework",
            "swiftui.framework",
            "libsystem_",
            "libobjc",
            "quartzcore",
            "appkit.framework",
            "dyld",
            "com.apple.nseventthread",
        ],
    )
}

fn contains_any(text: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| text.contains(needle))
}

fn source_hint_for_symbol(repo: Option<&Path>, symbol: &str) -> Result<Option<String>> {
    let Some(repo) = repo else {
        return Ok(None);
    };
    let Some(name) = source_function_name(symbol) else {
        return Ok(None);
    };
    let terms = [
        format!("func {name}"),
        format!("static func {name}"),
        format!("class func {name}"),
        format!("var {name}"),
        format!("let {name}"),
    ];
    find_source_line(repo, &terms)
}

fn source_hint_for_agg(repo: Option<&Path>, agg: &CpuAgg) -> Result<Option<String>> {
    if let Some(src) = source_hint_for_symbol(repo, &agg.symbol)? {
        return Ok(Some(src));
    }
    for symbol in symbols_from_text(&agg.first_excerpt) {
        let symbol = normalize_swift_symbol(&html_unescape(&symbol));
        if let Some(src) = source_hint_for_symbol(repo, &symbol)? {
            return Ok(Some(src));
        }
    }
    Ok(None)
}

fn source_function_name(symbol: &str) -> Option<String> {
    let normalized = normalize_swift_symbol(symbol);
    if normalized.contains("::") {
        return None;
    }
    let before_params = normalized.split('(').next().unwrap_or(&normalized);
    let name = before_params
        .rsplit(['.', '/', ' '])
        .next()
        .unwrap_or(before_params)
        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_');
    if name.len() >= 3 && name.chars().next().is_some_and(|c| c.is_ascii_alphabetic()) {
        Some(name.to_string())
    } else {
        None
    }
}

fn find_source_line(repo: &Path, terms: &[String]) -> Result<Option<String>> {
    let mut stack = vec![repo.to_path_buf()];
    let mut visited_files = 0usize;

    while let Some(path) = stack.pop() {
        if should_skip_path(&path) {
            continue;
        }
        let meta = match fs::metadata(&path) {
            Ok(meta) => meta,
            Err(_) => continue,
        };
        if meta.is_dir() {
            let mut entries = match fs::read_dir(&path) {
                Ok(entries) => entries
                    .flatten()
                    .map(|entry| entry.path())
                    .collect::<Vec<_>>(),
                Err(_) => continue,
            };
            entries.sort();
            stack.extend(entries.into_iter().rev());
            continue;
        }
        if path.extension().and_then(|ext| ext.to_str()) != Some("swift") || meta.len() > 2_000_000
        {
            continue;
        }
        visited_files += 1;
        if visited_files > 6000 {
            break;
        }

        let Ok(content) = fs::read_to_string(&path) else {
            continue;
        };
        for (idx, line) in content.lines().enumerate() {
            if terms.iter().any(|term| line.contains(term)) {
                let rel = path.strip_prefix(repo).unwrap_or(&path);
                let owner = owning_context(&content, idx).unwrap_or_default();
                let owner = if owner.is_empty() {
                    String::new()
                } else {
                    format!(" owner={owner}")
                };
                return Ok(Some(format!("{}:{}{}", rel.display(), idx + 1, owner)));
            }
        }
    }
    Ok(None)
}

fn owning_context(content: &str, line_index: usize) -> Option<String> {
    let lines = content.lines().take(line_index + 1).collect::<Vec<_>>();
    for line in lines.into_iter().rev().take(80) {
        let trimmed = line.trim();
        if trimmed.starts_with("func ")
            || trimmed.starts_with("static func ")
            || trimmed.starts_with("class func ")
            || trimmed.starts_with("actor ")
            || trimmed.starts_with("class ")
            || trimmed.starts_with("struct ")
            || trimmed.starts_with("extension ")
        {
            return Some(output::truncate_chars(trimmed, 80));
        }
    }
    None
}

fn should_skip_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    matches!(
        name,
        ".git"
            | ".build"
            | "build"
            | "DerivedData"
            | "node_modules"
            | "Pods"
            | "Carthage"
            | "target"
            | "xcuserdata"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncation_meta_cleared_per_preset_only() {
        let dir = tempfile::tempdir().unwrap();
        let conn = cache::open_db(&dir.path().join("t.db")).unwrap();
        cache::set_meta(&conn, "truncated:cpu:1:0", "true").unwrap();
        cache::set_meta(&conn, "truncated:gpu:1:2", "true").unwrap();
        cache::set_meta(&conn, "truncated:network:1:5", "true").unwrap();
        cache::clear_truncation_meta_for_presets(&conn, &["gpu"]).unwrap();
        let remaining = cache::meta_entries_with_prefix(&conn, "truncated:").unwrap();
        let keys = remaining
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>();
        assert!(keys.contains(&"truncated:cpu:1:0"));
        assert!(keys.contains(&"truncated:network:1:5"));
        assert!(!keys.contains(&"truncated:gpu:1:2"));
    }

    #[test]
    fn event_target_filter_matches_process() {
        assert!(row_matches_target_process(
            "process=PerfProbe (48240) task-uuid=abc",
            "PerfProbe"
        ));
        assert!(row_matches_target_process(
            "process=PerfProbe (48240)",
            "48240"
        ));
        assert!(!row_matches_target_process(
            "process=OtherApp (1)",
            "PerfProbe"
        ));
    }

    #[test]
    fn parses_rows_and_scores() {
        let xml = br#"
        <trace-query-result>
          <row id="1"><sample><symbol>ExampleDataStore.searchWithFTS</symbol><weight>4373.3 ms</weight><pct>68.1%</pct></sample></row>
          <row id="2"><sample><symbol>rowToClipboardItem</symbol><weight>1926.3 ms</weight><pct>30%</pct></sample></row>
        </trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows[0].flat_text.contains("searchWithFTS"));
        assert_eq!(max_percent(&rows[0].flat_text), Some(68.1));
        assert_eq!(max_time_ms(&rows[0].flat_text), Some(4373.3));
    }

    #[test]
    fn parses_escaped_xml_text_and_attributes() {
        let xml = br#"<trace-query-result><row category="A&amp;B"><symbol>Foo&lt;Bar&gt;&#65;</symbol></row></trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert!(rows[0].flat_text.contains("category=A&B"));
        assert!(
            rows[0].flat_text.contains("symbol=Foo<Bar>A"),
            "flat_text={:?}",
            rows[0].flat_text
        );
    }

    #[test]
    fn schema_columns_disambiguate_repeated_engineering_types() {
        let xml = br#"<trace-query-result><node><schema name="NetworkConnectionStats"><col><mnemonic>packets-in</mnemonic><name>Packets In</name><engineering-type>event-count</engineering-type></col><col><mnemonic>bytes-in</mnemonic><name>Bytes In</name><engineering-type>network-size-in-bytes</engineering-type></col><col><mnemonic>packets-out</mnemonic><name>Packets Out</name><engineering-type>event-count</engineering-type></col><col><mnemonic>bytes-out</mnemonic><name>Bytes Out</name><engineering-type>network-size-in-bytes</engineering-type></col></schema><row><event-count id="1" fmt="7">7</event-count><network-size-in-bytes id="2" fmt="1.5 KiB">1536</network-size-in-bytes><event-count id="3" fmt="4">4</event-count><network-size-in-bytes id="4" fmt="900 Bytes">900</network-size-in-bytes></row></node></trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert!(rows[0].flat_text.contains("packets-in=7"));
        assert!(rows[0].flat_text.contains("bytes-in=1.5 KiB"));
        assert!(rows[0].flat_text.contains("packets-out=4"));
        assert!(rows[0].flat_text.contains("bytes-out=900 Bytes"));
        assert_eq!(bytes_attr(&rows[0].flat_text, &["bytes-in"]), Some(1536.0));
    }

    #[test]
    fn extracts_symbol_hint() {
        let symbol = symbol_hint("symbol=ExampleDataStore.searchWithFTS 68.1%").unwrap();
        assert_eq!(symbol, "ExampleDataStore.searchWithFTS");
    }

    #[test]
    fn ignores_schema_only_exports() {
        let xml = br#"<trace-query-result><node><schema name="os-signpost"><col><name>Name</name></col></schema></node></trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn parses_empty_rows_from_track_details() {
        let xml = br#"<trace-query-result><node><row category="All Heap" persistent-bytes="1024" total-bytes="4096"/></node></trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].flat_text.contains("category=All Heap"));
        assert_eq!(
            memory_score(&rows[0].flat_text),
            Some(10280.96 / (1024.0 * 1024.0))
        );
    }

    #[test]
    fn resolves_reused_backtrace_refs_without_duplicate_values() {
        let xml = br#"<trace-query-result><row><thread id="2" fmt="Main Thread (0x1) (PerfProbe, pid: 1)"><tid id="3" fmt="0x1">1</tid></thread><weight id="4" fmt="1.00 ms">1000000</weight><tagged-backtrace id="5"><frame id="6" name="leaf" addr="0x1"><binary id="7" name="PerfProbe" path="/tmp/PerfProbe"/></frame><frame ref="6"/></tagged-backtrace></row><row><thread ref="2"/><weight ref="4"/><tagged-backtrace ref="5"/></row></trace-query-result>"#;
        let rows = parse_rows(xml, 10).unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows[0].flat_text.contains("thread=main"));
        assert!(!rows[0].flat_text.contains("tid=0x1"));
        assert!(rows[0]
            .flat_text
            .contains("stack=leaf [PerfProbe] < leaf [PerfProbe]"));
        assert!(rows[1]
            .flat_text
            .contains("stack=leaf [PerfProbe] < leaf [PerfProbe]"));
        assert!(!rows[1].flat_text.contains("weight=1000000"));
    }

    #[test]
    fn extracts_energy_process_hint() {
        let xml = br#"<trace-query-result><node><row><process id="2" fmt="Deck (7990)"><pid id="3" fmt="7990">7990</pid></process><duration id="7" fmt="551.45 ms">551446625</duration><system-cpu-percent id="49" fmt="77.6%">77.581604352</system-cpu-percent></row></node></trace-query-result>"#;
        let row = parse_rows(xml, 10).unwrap().remove(0);
        assert!(row.flat_text.contains("process=Deck (7990)"));
        assert_eq!(
            process_hint(&row.flat_text),
            Some("Deck (7990)".to_string())
        );
        assert_eq!(max_percent(&row.flat_text), Some(77.6));
    }

    #[test]
    fn supports_animation_ui_health_presets() {
        let schemas = vec![
            SchemaRef {
                run: "1".to_string(),
                table_index: 1,
                schema_name: "animation-hitches".to_string(),
                name: Some("Animation Hitches".to_string()),
                documentation: None,
                suggested_xpath: "/trace-toc/run[@number='1']/data/table[1]".to_string(),
            },
            SchemaRef {
                run: "1".to_string(),
                table_index: 2,
                schema_name: "swiftui-update".to_string(),
                name: Some("SwiftUI Updates".to_string()),
                documentation: None,
                suggested_xpath: "/trace-toc/run[@number='1']/data/table[2]".to_string(),
            },
            SchemaRef {
                run: "1".to_string(),
                table_index: 3,
                schema_name: "hang-risks".to_string(),
                name: Some("Health Issues".to_string()),
                documentation: None,
                suggested_xpath: "/trace-toc/run[@number='1']/data/table[3]".to_string(),
            },
        ];

        let animation = matching_schemas(&schemas, Preset::Animation);
        let ui = matching_schemas(&schemas, Preset::Ui);
        let health = matching_schemas(&schemas, Preset::Health);
        assert!(animation
            .iter()
            .any(|schema| schema.schema_name == "animation-hitches"));
        assert!(ui
            .iter()
            .any(|schema| schema.schema_name == "swiftui-update"));
        assert!(health
            .iter()
            .any(|schema| schema.schema_name == "hang-risks"));
    }

    #[test]
    fn scores_and_compacts_animation_ui_health_rows() {
        let animation = "name=CardFlip duration=240.0 ms hitch-count=2 dropped-frame-count=5 thread=Main Thread";
        let ui =
            "name=LayoutPass duration=80.0 ms subsystem=SwiftUI runloop=main thread=Main Thread";
        let health = "severity=critical issue=watchdog duration=1.2 s process=Deck";

        assert!(animation_score(animation, None, max_time_ms(animation)).unwrap() > 10_000.0);
        assert!(ui_score(ui, None, max_time_ms(ui)).unwrap() > 10_000.0);
        assert!(health_score(health, None, max_time_ms(health)).unwrap() > 100_000.0);
        assert!(animation_excerpt(animation).contains("dropped-frame-count=5"));
        assert!(ui_excerpt(ui).contains("runloop=main"));
        assert!(health_excerpt(health).contains("severity=critical"));
    }

    #[test]
    fn time_hint_ignores_addresses_and_prefers_duration_labels() {
        let text = "sample-time=00:12.733.679 thread=Deck addr=0x105f3545d weight=100.00 µs duration=1.50 ms";
        assert_eq!(max_time_ms(text), Some(1.5));
    }

    #[test]
    fn normalizes_swift_closure_to_parent_symbol() {
        let symbol = "partial apply for closure #1 in ExampleEmbeddingPipeline.makeVector(_:)";
        assert_eq!(
            normalize_swift_symbol(symbol),
            "ExampleEmbeddingPipeline.makeVector(_:)"
        );
    }

    #[test]
    fn symbol_query_matches_normalized_closure_text() {
        let row = IndexedRow {
            evidence_id: "ev:cpu:run1:table1:row1".to_string(),
            preset: "cpu".to_string(),
            run: "1".to_string(),
            table_index: 1,
            schema_name: "time-profile".to_string(),
            row_index: 1,
            symbol_hint: Some(
                "partial apply for closure #1 in ExampleEmbeddingPipeline.embeddingCache(_:)"
                    .to_string(),
            ),
            module_hint: Some("ExampleApp".to_string()),
            thread_hint: Some("Main Thread".to_string()),
            score: 1.0,
            percent_hint: None,
            time_ms_hint: Some(1.0),
            flat_text: "CoreNLP::ContextualWordEmbedding::fillWordVectors ExampleEmbeddingPipeline.embeddingCache".to_string(),
        };

        assert!(symbol_query_matches(&row, "embeddingCache"));
        assert!(symbol_query_matches(
            &row,
            "ExampleEmbeddingPipeline.embeddingCache"
        ));
    }

    #[test]
    fn gpu_overview_duration_variants_are_aggregated_as_statistics() {
        let row = |variant: u32, value: f64, evidence: &str| {
            IndexedRow {
            evidence_id: evidence.to_string(),
            preset: "gpu".to_string(),
            run: "1".to_string(),
            table_index: 12,
            schema_name: "metal-perf-overview-layer-duration-metric".to_string(),
            row_index: 1,
            symbol_hint: None,
            module_hint: Some("MetalGameProbe".to_string()),
            thread_hint: None,
            score: 1.0,
            percent_hint: None,
            time_ms_hint: Some(14.17),
            flat_text: format!(
                "start=00:02 duration=1.00 s value-in-ms={value:.4} number-of-frames=2 metric=6 metric-variant={variant} name=Client Present Lateness process-name=MetalGameProbe"
            ),
        }
        };
        let rows = vec![
            row(0, 8.0, "g:1:12:1"),
            row(1, 2.0, "g:1:12:2"),
            row(2, 14.0, "g:1:12:3"),
            row(3, 6.0, "g:1:12:4"),
        ];
        let findings = event_findings_from_rows(Preset::Gpu, rows, 5, 200);
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].evidence, "g:1:12:1");
        assert!(findings[0].excerpt.contains("avg=8ms"));
        assert!(findings[0].excerpt.contains("peak=14ms"));
        assert!(findings[0].excerpt.contains("n=1"));
        assert!(findings[0].excerpt.contains("frames=2"));
    }

    #[test]
    fn extracts_exact_row_xml_from_cached_table() {
        let xml = "<root><row><a>1</a></row><row><a>2</a></row><row a=\"3\"/></root>";
        assert_eq!(
            extract_xml_row(xml, 2).as_deref(),
            Some("<row><a>2</a></row>")
        );
        assert_eq!(extract_xml_row(xml, 3).as_deref(), Some("<row a=\"3\"/>"));
    }

    #[test]
    fn raw_rows_resolve_references_once() {
        let xml = r#"<root><row><string id="3" fmt="ProbeItem">ProbeItem</string></row><row><string ref="3"/><string ref="3"/><uint64 id="4" fmt="100">100</uint64></row></root>"#;
        let resolved = resolve_xml_row_refs(xml, 2).unwrap();
        assert!(resolved.contains("fmt=\"ProbeItem\""));
        assert!(resolved.contains("<string ref=\"3\"/>"));
        assert!(resolved.contains("fmt=\"100\""));
    }

    #[test]
    fn stack_frames_are_read_from_backtrace_key() {
        let frames = stack_frame_candidates(
            "duration=1 ms backtrace=fsync [libsystem_kernel.dylib] < performSQLiteWork(iteration:) [PerfProbe]",
        );
        assert!(frames.iter().any(|(symbol, binary)| {
            symbol == "performSQLiteWork(iteration:)" && binary.as_deref() == Some("PerfProbe")
        }));
    }

    #[test]
    fn evidence_ids_are_compact_and_legacy_ids_are_accepted() {
        let schema = SchemaRef {
            run: "2".to_string(),
            table_index: 7,
            schema_name: "time-profile".to_string(),
            name: None,
            documentation: None,
            suggested_xpath: String::new(),
        };
        assert_eq!(table_evidence_id(Preset::Cpu, &schema), "c:2:7");
        assert_eq!(row_evidence_id(Preset::Cpu, &schema, 99), "c:2:7:99");
        assert_eq!(
            normalize_evidence_input("ev:cpu:run2:table7:row99"),
            "c:2:7:99"
        );
        assert_eq!(
            normalize_evidence_input("ev:thread-state:run2:table7"),
            "ts:2:7"
        );
    }

    #[test]
    fn rca_includes_generic_app_frame_hotspot() {
        let agg = CpuAgg {
            symbol: "FeedController.updateLayout()".to_string(),
            module: Some("Deck".to_string()),
            thread: Some("Main Thread".to_string()),
            total_weight: 220.0,
            unit: "ms",
            sample_count: 3,
            first_evidence: "ev:c:1:1:8".to_string(),
            first_schema: "time-profile".to_string(),
            first_excerpt: "process=Deck thread=Main Thread name=FeedController.updateLayout()"
                .to_string(),
        };

        let lines = rca_lines(&[agg], &[], None, Some("Deck")).unwrap();
        assert!(lines.iter().any(|line| line.starts_with("P0 main_app")));
    }

    #[test]
    fn summary_trimming_enforces_approximate_budget() {
        let findings = (1..=12)
            .map(|index| Finding {
                id: format!("cpu.hotspot.{index}"),
                severity: "medium",
                title: format!("ExampleApp.hotspotNumber{index}"),
                symbol: Some(format!("ExampleApp.hotspotNumber{index}")),
                module: Some("ExampleApp".to_string()),
                thread: Some("Main Thread".to_string()),
                score: 100.0,
                percent_hint: Some(10.0),
                time_ms_hint: Some(100.0),
                schema: "time-profile".to_string(),
                evidence: format!("ev:c:1:1:{index}"),
                excerpt: "name=ExampleApp.hotspot thread=Main Thread weight=100 ms ".repeat(8),
                next: format!(
                    "aitrace drill /very/long/path/to/a/trace/bundle/ExampleApp.trace ev:c:1:1:{index} --depth 8 --budget 1000"
                ),
            })
            .collect::<Vec<_>>();
        let mut output = SummaryOutput {
            kind: "aitrace.summary.v1",
            trace: "/very/long/path/to/a/trace/bundle/ExampleApp.trace".to_string(),
            preset: "cpu".to_string(),
            run: Some("1".to_string()),
            cache_db: None,
            target: Some("ExampleApp".to_string()),
            thread: None,
            coverage: Coverage {
                indexed_rows_for_preset: 10_000,
                shown_findings: findings.len(),
                budget_chars: 1200,
                hidden_system_frames: "folded",
                capped_tables: None,
                counts: None,
                note: "schema-aware compact summary; use evidence IDs for drill/raw".to_string(),
            },
            findings,
            next_commands: vec![
                "aitrace drill /very/long/path/to/a/trace/bundle/ExampleApp.trace ev:c:1:1:1 --budget 1000".to_string(),
            ],
        };

        trim_summary_to_budget(&mut output, 1200, OutputFormat::AiYaml);
        assert!(output::yaml_char_len(&output) <= 1200);
        assert_eq!(output.coverage.shown_findings, output.findings.len());
        assert!(output.findings.len() < 12);
    }
}
