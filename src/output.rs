use crate::cli::OutputFormat;
use anyhow::Result;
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
        OutputFormat::AiYaml => yaml_char_len(value),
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
                } else if matches!(key_name.as_deref(), Some("kind") | Some("v")) {
                    compact_kind_value(value)
                } else if key_name.as_deref() == Some("thread") {
                    compact_thread_value(value)
                } else if key_name.as_deref() == Some("schemas") {
                    compact_schema_table(value)
                } else if matches!(key_name.as_deref(), Some("findings") | Some("matches")) {
                    compact_finding_table(value, trace)
                } else if key_name.as_deref() == Some("coverage") {
                    compact_coverage(value)
                } else if matches!(
                    key_name.as_deref(),
                    Some("nearby_evidence") | Some("nearby")
                ) {
                    compact_row_excerpt_table(value)
                } else {
                    compact_value_inner(value, trace)
                };
                let value = if matches!(
                    key_name.as_deref(),
                    Some("next_commands") | Some("recommended_next") | Some("next")
                ) {
                    add_trace_assignment(value, trace)
                } else {
                    value
                };
                let key = match key {
                    Value::String(key) => Value::String(compact_key(&key).to_string()),
                    key => key,
                };
                out.insert(key, value);
            }
            remove_duplicate_value(&mut out, "ti", "sym");
            remove_duplicate_value(&mut out, "s", "ms");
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

fn compact_schema_table(value: Value) -> Value {
    let Value::Sequence(rows) = value else {
        return value;
    };
    if rows.is_empty() || rows.iter().any(|row| !row.is_mapping()) {
        return Value::Sequence(rows);
    }

    #[derive(Eq, PartialEq)]
    struct SchemaRowKey {
        run: String,
        schema: String,
        name: String,
    }

    let mut include_name = false;
    let mut groups: Vec<(SchemaRowKey, Vec<usize>)> = Vec::new();
    for row in &rows {
        let row = row.as_mapping().expect("validated schema row");
        let get = |key: &str| {
            row.get(Value::String(key.to_string()))
                .map(yaml_scalar_text)
                .unwrap_or_default()
        };
        let key = SchemaRowKey {
            run: get("r"),
            schema: get("s"),
            name: get("n"),
        };
        if !key.name.is_empty() {
            include_name = true;
        }
        let index = get("i").parse::<usize>().unwrap_or(usize::MAX);
        if let Some((_, indices)) = groups.iter_mut().find(|(group, _)| *group == key) {
            indices.push(index);
        } else {
            groups.push((key, vec![index]));
        }
    }

    let mut table = if include_name {
        String::from("run|tables|schema|name")
    } else {
        String::from("run|tables|schema")
    };
    for (key, indices) in groups {
        let mut fields = vec![
            escape_schema_table_field(&key.run),
            compress_index_list(&indices),
            escape_schema_table_field(&key.schema),
        ];
        if include_name {
            fields.push(escape_schema_table_field(&key.name));
        }
        table.push('\n');
        table.push_str(&fields.join("|"));
    }
    Value::String(table)
}

fn escape_schema_table_field(value: &str) -> String {
    value
        .replace('|', "\\|")
        .replace('\t', " ")
        .replace('\n', "\\n")
}

fn compress_index_list(indices: &[usize]) -> String {
    let mut indices = indices.to_vec();
    indices.sort_unstable();
    indices.dedup();
    let mut out = String::new();
    let mut pos = 0;
    while pos < indices.len() {
        let start = indices[pos];
        let mut end = start;
        while pos + 1 < indices.len() && indices[pos + 1] == end.saturating_add(1) {
            pos += 1;
            end = indices[pos];
        }
        if !out.is_empty() {
            out.push(',');
        }
        if end > start {
            out.push_str(&format!("{start}-{end}"));
        } else {
            out.push_str(&start.to_string());
        }
        pos += 1;
    }
    out
}

fn compact_row_excerpt_table(value: Value) -> Value {
    let Value::Sequence(rows) = value else {
        return value;
    };
    if rows.is_empty() || rows.iter().any(|row| !row.is_mapping()) {
        return Value::Sequence(rows);
    }
    let mut table = String::from("evidence|row|score|detail");
    for row in rows {
        let row = row.as_mapping().expect("validated row excerpt");
        let get = |key: &str| {
            row.get(Value::String(key.to_string()))
                .map(yaml_scalar_text)
                .unwrap_or_default()
        };
        table.push('\n');
        table.push_str(
            &[
                get("evidence"),
                get("row_index"),
                get("score"),
                get("excerpt"),
            ]
            .into_iter()
            .map(|value| escape_schema_table_field(&value))
            .collect::<Vec<_>>()
            .join("|"),
        );
    }
    Value::String(table)
}

fn compact_coverage(value: Value) -> Value {
    let Value::Mapping(mapping) = value else {
        return value;
    };
    let mut parts = Vec::new();
    for (key, value) in mapping {
        let key = key.as_str().map(compact_key).unwrap_or("coverage");
        let value = yaml_scalar_text(&value);
        if value.is_empty() {
            continue;
        }
        if value.chars().any(char::is_whitespace) {
            parts.push(format!("{key}={:?}", value));
        } else {
            parts.push(format!("{key}={value}"));
        }
    }
    Value::String(parts.join(" "))
}

fn compact_finding_table(value: Value, trace: Option<&str>) -> Value {
    let Value::Sequence(rows) = value else {
        return value;
    };
    if rows.is_empty() {
        return Value::Sequence(rows);
    }
    if rows.iter().any(|row| !row.is_mapping()) {
        return Value::Sequence(rows);
    }

    let columns = [
        ("id", "i"),
        ("severity", "severity"),
        ("title", "title"),
        ("symbol", "symbol"),
        ("module", "module"),
        ("thread", "thread"),
        ("score", "score"),
        ("percent_hint", "pct"),
        ("time_ms_hint", "ms"),
        ("schema", "schema"),
        ("evidence", "evidence"),
        ("excerpt", "detail"),
        ("next", "next"),
    ];
    let present = columns
        .iter()
        .filter(|(key, _)| {
            rows.iter().any(|row| {
                row.as_mapping()
                    .and_then(|row| row.get(Value::String((*key).to_string())))
                    .is_some_and(|value| !yaml_scalar_text(value).is_empty())
            })
        })
        .collect::<Vec<_>>();
    let uniform_value = |key: &str| -> Option<String> {
        let mut values = rows.iter().map(|row| {
            row.as_mapping()
                .and_then(|row| row.get(Value::String(key.to_string())))
                .map(yaml_scalar_text)
                .unwrap_or_default()
        });
        let first = values.next()?;
        (!first.is_empty() && values.all(|value| value == first)).then_some(first)
    };
    let mut metadata = Vec::new();
    let mut present = present;
    for (key, short) in [
        ("schema", "schema"),
        ("module", "module"),
        ("thread", "thread"),
    ] {
        if let Some(value) = uniform_value(key) {
            metadata.push(format!("{short}={}", escape_schema_table_field(&value)));
            present.retain(|(present_key, _)| *present_key != key);
        }
    }
    let compacted_next_values = rows
        .iter()
        .map(|row| {
            let row = row.as_mapping().expect("validated finding row");
            let next = row
                .get(Value::String("next".to_string()))
                .map(yaml_scalar_text)
                .unwrap_or_default();
            let evidence = row
                .get(Value::String("evidence".to_string()))
                .map(yaml_scalar_text);
            match compact_string_value(Value::String(next), trace, evidence.as_deref()) {
                Value::String(value) => value,
                _ => String::new(),
            }
        })
        .collect::<Vec<_>>();
    if let Some(first) = compacted_next_values
        .first()
        .filter(|value| !value.is_empty())
    {
        if compacted_next_values.iter().all(|value| value == first) {
            metadata.push(format!("next={}", escape_schema_table_field(first)));
            present.retain(|(key, _)| *key != "next");
        }
    }
    let schema_prefix = if present.iter().any(|(key, _)| *key == "schema") {
        let values = rows
            .iter()
            .filter_map(|row| {
                row.as_mapping()
                    .and_then(|row| row.get(Value::String("schema".to_string())))
                    .map(yaml_scalar_text)
                    .filter(|value| !value.is_empty())
            })
            .collect::<Vec<_>>();
        common_compressible_prefix(&values).filter(|prefix| prefix.len() >= 12)
    } else {
        None
    };
    if let Some(prefix) = schema_prefix.as_deref() {
        metadata.push(format!(
            "schema-prefix={}",
            escape_schema_table_field(prefix)
        ));
    }
    let ids_are_positional = rows.iter().enumerate().all(|(index, row)| {
        row.as_mapping()
            .and_then(|row| row.get(Value::String("id".to_string())))
            .map(yaml_scalar_text)
            .is_some_and(|id| id.ends_with(&format!(".hotspot.{}", index + 1)))
    });
    if ids_are_positional {
        present.retain(|(key, _)| *key != "id");
    }
    let symbol_is_title = rows.iter().all(|row| {
        let row = row.as_mapping().expect("validated finding row");
        let symbol = row
            .get(Value::String("symbol".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        let title = row
            .get(Value::String("title".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        !symbol.is_empty() && symbol == title
    });
    if symbol_is_title {
        present.retain(|(key, _)| *key != "symbol");
    }
    let module_is_title = rows.iter().all(|row| {
        let row = row.as_mapping().expect("validated finding row");
        let module = row
            .get(Value::String("module".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        let title = row
            .get(Value::String("title".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        !module.is_empty() && (module == title || title.starts_with(&format!("{module}/")))
    });
    if module_is_title {
        present.retain(|(key, _)| *key != "module");
    }
    let time_is_score = rows.iter().all(|row| {
        let row = row.as_mapping().expect("validated finding row");
        let score = row
            .get(Value::String("score".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        let time_ms = row
            .get(Value::String("time_ms_hint".to_string()))
            .map(yaml_scalar_text)
            .unwrap_or_default();
        !time_ms.is_empty() && numeric_text_eq(&score, &time_ms)
    });
    if time_is_score {
        present.retain(|(key, _)| *key != "time_ms_hint");
    }
    let mut table = metadata.join("\n");
    if !table.is_empty() {
        table.push('\n');
    }
    table.push_str(
        &present
            .iter()
            .map(|(_, short)| *short)
            .collect::<Vec<_>>()
            .join("|"),
    );
    for row in rows {
        let row = row.as_mapping().expect("validated finding row");
        table.push('\n');
        let fields = present
            .iter()
            .map(|(key, _)| {
                let value = row
                    .get(Value::String((*key).to_string()))
                    .map(yaml_scalar_text)
                    .unwrap_or_default();
                let value = if *key == "next" {
                    let evidence = row
                        .get(Value::String("evidence".to_string()))
                        .map(yaml_scalar_text);
                    match compact_string_value(Value::String(value), trace, evidence.as_deref()) {
                        Value::String(value) => value,
                        _ => String::new(),
                    }
                } else {
                    value
                };
                let value = if *key == "schema" {
                    schema_prefix
                        .as_deref()
                        .and_then(|prefix| value.strip_prefix(prefix).map(str::to_string))
                        .unwrap_or(value)
                } else {
                    value
                };
                escape_schema_table_field(&value)
            })
            .collect::<Vec<_>>();
        table.push_str(&fields.join("|"));
    }
    Value::String(table)
}

fn common_compressible_prefix(values: &[String]) -> Option<String> {
    let first = values.first()?;
    let mut prefix_len = first.len();
    for value in &values[1..] {
        prefix_len = first
            .char_indices()
            .zip(value.char_indices())
            .take_while(|((_, left), (_, right))| left == right)
            .map(|((index, ch), _)| index + ch.len_utf8())
            .last()
            .unwrap_or(0);
        if prefix_len == 0 {
            return None;
        }
    }
    let delimiter = first[..prefix_len]
        .char_indices()
        .rev()
        .find(|(_, ch)| matches!(ch, '-' | '_' | '.' | ':'))
        .map(|(index, ch)| index + ch.len_utf8())?;
    (delimiter >= 12).then(|| first[..delimiter].to_string())
}

fn numeric_text_eq(left: &str, right: &str) -> bool {
    match (left.parse::<f64>(), right.parse::<f64>()) {
        (Ok(left), Ok(right)) => (left - right).abs() < 0.000_001,
        _ => left == right,
    }
}

fn yaml_scalar_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        other => serde_yaml::to_string(other).unwrap_or_default(),
    }
}

fn remove_duplicate_value(mapping: &mut Mapping, primary: &str, duplicate: &str) {
    let duplicate_key = Value::String(duplicate.to_string());
    let should_remove = mapping
        .get(Value::String(primary.to_string()))
        .zip(mapping.get(&duplicate_key))
        .is_some_and(|(primary, duplicate)| primary == duplicate);
    if should_remove {
        mapping.remove(&duplicate_key);
    }
}

fn add_trace_assignment(value: Value, trace: Option<&str>) -> Value {
    let Some(trace) = trace.filter(|trace| !trace.is_empty()) else {
        return value;
    };
    let Value::Sequence(values) = value else {
        return value;
    };
    if !values.iter().any(|value| {
        value
            .as_str()
            .is_some_and(|command| command.contains("$TRACE"))
    }) {
        return Value::Sequence(values);
    }
    let mut out = Vec::with_capacity(values.len() + 1);
    out.push(Value::String(format!("TRACE={}", shell_quote(trace))));
    out.extend(values);
    Value::Sequence(out)
}

fn shell_quote(value: &str) -> String {
    if value
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':'))
    {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

fn compact_thread_value(value: Value) -> Value {
    let Value::String(text) = value else {
        return value;
    };
    if text.to_ascii_lowercase().contains("main thread") {
        return Value::String("main".to_string());
    }
    let name = text.split(" (").next().unwrap_or(&text).trim();
    if let Some(tid) = text
        .split("(0x")
        .nth(1)
        .and_then(|rest| rest.split(')').next())
        .map(str::trim)
        .filter(|tid| !tid.is_empty())
    {
        return Value::String(format!("{}@{}", name.replace(' ', "_"), tid));
    }
    Value::String(text)
}

fn compact_kind_value(value: Value) -> Value {
    let Value::String(text) = value else {
        return value;
    };
    let Some(rest) = text.strip_prefix("aitrace.") else {
        return Value::String(text);
    };
    Value::String(rest.strip_suffix(".v1").unwrap_or(rest).replace('.', "-"))
}

fn compact_string_value(value: Value, trace: Option<&str>, evidence: Option<&str>) -> Value {
    if let Value::Sequence(values) = value {
        return Value::Sequence(
            values
                .into_iter()
                .map(|value| compact_string_value(value, trace, evidence))
                .collect(),
        );
    }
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
        "kind" => "type",
        "supported_presets" | "selected_presets" => "presets",
        "trace_fingerprint" => "fingerprint",
        "available_views" => "views",
        "recommended_next" | "next_commands" => "next",
        "exported_tables" => "tables",
        "indexed_rows" | "indexed_rows_for_preset" | "rows_indexed" => "rows",
        "shown_findings" => "shown",
        "budget_chars" => "budget",
        "hidden_system_frames" => "system_rows",
        "resolved_evidence" => "evidence",
        "nearby_evidence" => "nearby",
        "interpretation_hints" => "hints",
        "row_index" => "row",
        "table_index" => "table",
        other => other,
    }
}

pub fn truncate_chars(input: &str, budget: usize) -> String {
    if input.chars().count() <= budget {
        return input.to_string();
    }

    let keep = budget.saturating_sub(1);
    let mut out = input.chars().take(keep).collect::<String>();
    out.push('…');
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
        assert!(compact.contains("evidence: ev:c:1:1:1"));
        assert!(compact.contains("percent_hint: 10.0"));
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
    fn compact_output_uses_tables_and_sequence_command_placeholders() {
        let value = serde_yaml::from_str::<Value>(
            r#"
trace: fixtures/cpu.trace
schemas:
- r: '1'
  i: 14
  s: time-profile
next:
- aitrace drill fixtures/cpu.trace c:1:14:6
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains("schemas: |-"));
        assert!(compact.contains("run|tables|schema"));
        assert!(compact.contains("1|14|time-profile"));
        assert!(compact.contains("- aitrace drill $TRACE c:1:14:6"));
    }

    #[test]
    fn compact_output_compacts_nearby_rows_as_pipe_table() {
        let value = serde_yaml::from_str::<Value>(
            r#"
nearby_evidence:
- evidence: m:1:2:1
  row_index: 1
  score: 0.0
  excerpt: size=48 responsible-frame=IOGPULogLeak
- evidence: m:1:2:2
  row_index: 2
  score: 1.0
  excerpt: size=80 responsible-frame=IOGPULogLeak
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains("nearby: |-"));
        assert!(compact.contains("evidence|row|score|detail"));
        assert!(compact.contains("m:1:2:1|1|0.0|size=48"));
        assert!(!compact.contains("row_index:"));
    }

    #[test]
    fn compact_output_inlines_coverage_without_dropping_values() {
        let value = serde_yaml::from_str::<Value>(
            r#"
coverage:
  indexed_rows_for_preset: 5423
  shown_findings: 8
  budget_chars: 1200
  hidden_system_frames: hidden
  note: partial coverage; counts are lower bounds
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains(
            "coverage: rows=5423 shown=8 budget=1200 system_rows=hidden note=\"partial coverage; counts are lower bounds\""
        ));
    }

    #[test]
    fn compact_output_compacts_findings_as_pipe_table() {
        let value = serde_yaml::from_str::<Value>(
            r#"
findings:
- id: network.hotspot.1
  severity: low
  title: code (863)
  score: 140.5
  schema: NetworkConnectionStats
  evidence: n:1:18:1
  excerpt: conn=tcp4 in=687 Bytes
- id: network.hotspot.2
  severity: low
  title: devin-remote
  score: 31.1
  schema: NetworkConnectionStats
  evidence: n:1:18:2
  excerpt: conn=tcp4 in=598 Bytes
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains("findings: |-"));
        assert!(compact.contains("schema=NetworkConnectionStats"));
        assert!(compact.contains("severity|title|score|evidence|detail"));
        assert!(compact.contains("low|code (863)|140.5"));
        assert!(!compact.contains("network.hotspot.1|low"));
        assert!(!compact.contains("percent_hint"));
    }

    #[test]
    fn compact_findings_share_long_schema_prefixes() {
        let value = serde_yaml::from_str::<Value>(
            r#"
findings:
- id: gpu.hotspot.1
  severity: high
  title: Skipped Frames
  score: 10
  schema: metal-perf-overview-layer-count-metric
  evidence: g:1:28:2
  excerpt: sum=144
- id: gpu.hotspot.2
  severity: low
  title: Frame Interval
  score: 1
  schema: metal-perf-overview-layer-duration-metric
  evidence: g:1:12:1
  excerpt: avg=8ms
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains("schema-prefix=metal-perf-overview-layer-"));
        assert!(compact.contains("|count-metric|"));
        assert!(compact.contains("|duration-metric|"));
        assert!(!compact.contains("|metal-perf-overview-layer-count-metric|"));
    }

    #[test]
    fn compact_output_hoists_uniform_next_and_makes_trace_copyable() {
        let value = serde_yaml::from_str::<Value>(
            r#"
trace: fixtures/system-trace.trace
next_commands:
- aitrace drill fixtures/system-trace.trace ts:1:13:22 --budget 1000
findings:
- id: thread-state.hotspot.1
  severity: medium
  title: main Blocked
  score: 1020.4
  schema: thread-state
  evidence: ts:1:67:1
  next: aitrace drill fixtures/system-trace.trace ts:1:67:1 --depth 8 --budget 1000
- id: thread-state.hotspot.2
  severity: low
  title: worker Blocked
  score: 709.8
  schema: thread-state
  evidence: ts:1:13:14
  next: aitrace drill fixtures/system-trace.trace ts:1:13:14 --depth 8 --budget 1000
"#,
        )
        .unwrap();
        let compact = serde_yaml::to_string(&compact_value(value)).unwrap();
        assert!(compact.contains("next=aitrace drill $TRACE $EV --depth 8 --budget 1000"));
        assert!(compact.contains("severity|title|score|evidence"));
        assert!(compact.contains("- TRACE=fixtures/system-trace.trace"));
        assert!(compact.contains("- aitrace drill $TRACE ts:1:13:22 --budget 1000"));
        assert!(!compact.contains("|next"));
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
        assert!(compact.contains("findings:"));
        assert!(compact.contains("ev:c:1:2:3"));
        assert!(compact.contains("aitrace drill $TRACE $EV --depth 8 --budget 1000"));
        assert!(compact.len() * 100 / verbose.len() < 90);
    }
}
