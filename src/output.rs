use crate::cli::OutputFormat;
use anyhow::{bail, Result};
use serde::Serialize;
use serde_yaml::{Mapping, Value};

pub fn print<T: Serialize>(format: OutputFormat, value: &T) -> Result<()> {
    match format {
        OutputFormat::AiYaml => {
            println!("{}", serde_yaml::to_string(value)?);
        }
        OutputFormat::AiCompact => {
            let value = serde_yaml::to_value(value)?;
            println!("{}", serde_yaml::to_string(&compact_value(value))?);
        }
        OutputFormat::Json => {
            println!("{}", serde_json::to_string_pretty(value)?);
        }
        OutputFormat::Md => {
            bail!("markdown output is planned but not implemented in v0.1. Use --format ai-yaml or --format json");
        }
    }
    Ok(())
}

pub fn yaml_char_len<T: Serialize>(value: &T) -> usize {
    serde_yaml::to_string(value)
        .map(|text| text.chars().count())
        .unwrap_or(usize::MAX)
}

pub fn char_len<T: Serialize>(format: OutputFormat, value: &T) -> usize {
    match format {
        OutputFormat::AiYaml | OutputFormat::Md => yaml_char_len(value),
        OutputFormat::AiCompact => serde_yaml::to_value(value)
            .map(|value| {
                serde_yaml::to_string(&compact_value(value))
                    .map(|text| text.chars().count())
                    .unwrap_or(usize::MAX)
            })
            .unwrap_or(usize::MAX),
        OutputFormat::Json => serde_json::to_string_pretty(value)
            .map(|text| text.chars().count())
            .unwrap_or(usize::MAX),
    }
}

fn compact_value(value: Value) -> Value {
    let trace = match &value {
        Value::Mapping(mapping) => mapping
            .get(Value::String("trace".to_string()))
            .and_then(Value::as_str)
            .map(ToString::to_string),
        _ => None,
    };
    compact_value_inner(value, trace.as_deref())
}

fn compact_value_inner(value: Value, trace: Option<&str>) -> Value {
    match value {
        Value::Mapping(mapping) => {
            let evidence = mapping
                .get(Value::String("evidence".to_string()))
                .and_then(Value::as_str)
                .map(ToString::to_string);
            let mut out = Mapping::new();
            for (key, value) in mapping {
                let key_name = key.as_str().map(ToString::to_string);
                let value = if key_name.as_deref() == Some("next") {
                    compact_string_value(value, trace, evidence.as_deref())
                } else {
                    compact_value_inner(value, trace)
                };
                let key = match key {
                    Value::String(key) => Value::String(compact_key(&key).to_string()),
                    key => key,
                };
                out.insert(key, value);
            }
            Value::Mapping(out)
        }
        Value::Sequence(values) => Value::Sequence(
            values
                .into_iter()
                .map(|value| compact_value_inner(value, trace))
                .collect(),
        ),
        value => compact_string_value(value, trace, None),
    }
}

fn compact_string_value(value: Value, trace: Option<&str>, evidence: Option<&str>) -> Value {
    let Value::String(text) = value else {
        return value;
    };
    if !text.starts_with("aitrace ") {
        return Value::String(text);
    }
    let mut compact = text;
    if let Some(trace) = trace.filter(|trace| !trace.is_empty()) {
        compact = compact.replace(trace, "$TRACE");
        compact = compact.replace("'$TRACE'", "$TRACE");
    }
    if let Some(evidence) = evidence.filter(|evidence| !evidence.is_empty()) {
        compact = compact.replace(evidence, "$EV");
    }
    Value::String(compact)
}

fn compact_key(key: &str) -> &str {
    match key {
        "kind" => "k",
        "status" => "st",
        "checks" => "ch",
        "detail" => "d",
        "supported_presets" => "sp",
        "notes" => "nt",
        "trace_fingerprint" => "tf",
        "cache_dir" => "cd",
        "db_path" => "db",
        "trace" => "t",
        "runs" => "r",
        "schemas" => "sch",
        "available_views" => "av",
        "recommended_next" => "rn",
        "cache" => "c",
        "cache_db" => "cdb",
        "selected_presets" => "sp",
        "exported_tables" => "et",
        "indexed_rows" => "ir",
        "warnings" => "w",
        "next_commands" => "nx",
        "preset" => "p",
        "run" => "r",
        "target" => "tg",
        "thread" => "th",
        "coverage" => "cov",
        "indexed_rows_for_preset" => "ir",
        "shown_findings" => "sf",
        "budget_chars" => "b",
        "hidden_system_frames" => "hs",
        "note" => "nt",
        "findings" => "f",
        "query" => "q",
        "matches" => "m",
        "resolved_evidence" => "re",
        "focus" => "fo",
        "nearby_evidence" => "ne",
        "interpretation_hints" => "ih",
        "raw_kind" => "rk",
        "nearby" => "nb",
        "id" => "i",
        "severity" => "sev",
        "title" => "ti",
        "symbol" => "sym",
        "module" => "mod",
        "score" => "s",
        "percent_hint" => "pct",
        "time_ms_hint" => "ms",
        "schema" => "sch",
        "schema_name" => "sch",
        "evidence" => "ev",
        "excerpt" => "ex",
        "next" => "nx",
        "row_index" => "ri",
        "rows_indexed" => "ri",
        "table_index" => "tbi",
        "bytes" => "by",
        "text" => "tx",
        "name" => "n",
        "documentation" => "doc",
        "xpath" => "xp",
        other => other,
    }
}

pub fn truncate_chars(input: &str, budget: usize) -> String {
    if input.chars().count() <= budget {
        return input.to_string();
    }

    let keep = budget.saturating_sub(32);
    let mut out = input.chars().take(keep).collect::<String>();
    out.push_str("… [truncated]");
    out
}

pub fn one_line(input: &str) -> String {
    input
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim()
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[derive(Serialize)]
    struct CompactProbe {
        evidence: &'static str,
        percent_hint: f64,
        time_ms_hint: f64,
        next_commands: Vec<&'static str>,
    }

    #[test]
    fn compact_output_shortens_keys_recursively() {
        let probe = CompactProbe {
            evidence: "ev:c:1:1:1",
            percent_hint: 10.0,
            time_ms_hint: 20.0,
            next_commands: vec!["aitrace drill Deck.trace ev:c:1:1:1"],
        };
        let compact =
            serde_yaml::to_string(&compact_value(serde_yaml::to_value(&probe).unwrap())).unwrap();
        let verbose = serde_yaml::to_string(&probe).unwrap();
        assert!(compact.contains("ev: ev:c:1:1:1"));
        assert!(compact.contains("pct: 10.0"));
        assert!(compact.len() < verbose.len());
    }

    #[derive(Serialize)]
    struct NestedProbe {
        trace: &'static str,
        findings: Vec<NestedFinding>,
    }

    #[derive(Serialize)]
    struct NestedFinding {
        evidence: &'static str,
        next: &'static str,
    }

    #[test]
    fn compact_output_compacts_nested_commands_with_placeholders() {
        let probe = NestedProbe {
            trace: "/tmp/Long Example.trace",
            findings: vec![NestedFinding {
                evidence: "ev:c:1:2:3",
                next: "aitrace drill /tmp/Long Example.trace ev:c:1:2:3 --depth 8 --budget 1000",
            }],
        };
        let compact =
            serde_yaml::to_string(&compact_value(serde_yaml::to_value(&probe).unwrap())).unwrap();
        let verbose = serde_yaml::to_string(&probe).unwrap();
        assert!(compact.contains("f:"));
        assert!(compact.contains("ev: ev:c:1:2:3"));
        assert!(compact.contains("nx: aitrace drill $TRACE $EV --depth 8 --budget 1000"));
        assert!(compact.len() * 100 / verbose.len() < 75);
    }
}
