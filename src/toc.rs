use anyhow::Result;
use quick_xml::events::BytesStart;
use quick_xml::events::Event;
use quick_xml::Reader;
use serde::Serialize;
use std::io::Cursor;

#[derive(Debug, Clone, Serialize)]
pub struct RunRef {
    pub number: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_pid: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SchemaRef {
    pub run: String,
    pub table_index: usize,
    pub schema_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub documentation: Option<String>,
    pub suggested_xpath: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Toc {
    pub runs: Vec<RunRef>,
    pub schemas: Vec<SchemaRef>,
    pub template_name: Option<String>,
}

#[derive(Debug, Clone)]
struct TableContext {
    index: usize,
    schema: Option<String>,
    name: Option<String>,
    documentation: Option<String>,
}

#[derive(Debug, Clone)]
struct TrackContext {
    index: usize,
    name: String,
    detail_index: usize,
}

pub fn parse_toc(xml: &[u8]) -> Result<Toc> {
    let mut reader = Reader::from_reader(Cursor::new(xml));
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();
    let mut runs = Vec::<RunRef>::new();
    let mut schemas = Vec::new();

    let mut current_run = "1".to_string();
    let mut table_index = 0usize;
    let mut track_index = 0usize;
    let mut table_stack: Vec<TableContext> = Vec::new();
    let mut track_stack: Vec<TrackContext> = Vec::new();
    let mut in_template_name = false;
    let mut in_target = false;
    let mut template_name = String::new();

    loop {
        match reader.read_event_into(&mut buf)? {
            Event::Start(e) if e.name().as_ref() == b"target" => {
                in_target = true;
            }
            Event::End(e) if e.name().as_ref() == b"target" => {
                in_target = false;
            }
            Event::Empty(e) if in_target && e.name().as_ref() == b"process" => {
                if let Some(run) = runs.last_mut() {
                    if run.target_name.is_none() {
                        run.target_name = attr(&e, b"name");
                    }
                    if run.target_pid.is_none() {
                        run.target_pid = attr(&e, b"pid");
                    }
                }
            }
            Event::Start(e) if e.name().as_ref() == b"template-name" => {
                in_template_name = true;
            }
            Event::End(e) if e.name().as_ref() == b"template-name" => {
                in_template_name = false;
            }
            Event::Text(e) if in_template_name => {
                template_name.push_str(String::from_utf8_lossy(e.as_ref()).trim());
            }
            Event::Start(e) if e.name().as_ref() == b"run" => {
                table_index = 0;
                track_index = 0;
                current_run = attr(&e, b"number")
                    .or_else(|| attr(&e, b"id"))
                    .unwrap_or_else(|| (runs.len() + 1).to_string());
                runs.push(RunRef {
                    number: current_run.clone(),
                    name: attr(&e, b"name"),
                    target_name: attr(&e, b"target-name")
                        .or_else(|| attr(&e, b"target"))
                        .or_else(|| attr(&e, b"process")),
                    target_pid: attr(&e, b"target-pid").or_else(|| attr(&e, b"pid")),
                });
            }
            Event::Start(e) if e.name().as_ref() == b"table" => {
                table_index += 1;
                let idx = table_index;
                let schema = attr(&e, b"schema")
                    .or_else(|| attr(&e, b"schema-name"))
                    .or_else(|| attr(&e, b"name"));
                let name = attr(&e, b"name");
                let documentation = attr(&e, b"documentation").or_else(|| attr(&e, b"description"));
                if let Some(schema_name) = schema.clone() {
                    schemas.push(SchemaRef {
                        run: current_run.clone(),
                        table_index: idx,
                        schema_name,
                        name: name.clone(),
                        documentation: documentation.clone(),
                        suggested_xpath: xpath_for(&current_run, idx, schema.as_deref()),
                    });
                }
                table_stack.push(TableContext {
                    index: idx,
                    schema,
                    name,
                    documentation,
                });
            }
            Event::End(e) if e.name().as_ref() == b"table" => {
                table_stack.pop();
            }
            Event::Start(e) if e.name().as_ref() == b"track" => {
                track_index += 1;
                track_stack.push(TrackContext {
                    index: track_index,
                    name: attr(&e, b"name").unwrap_or_else(|| format!("Track {track_index}")),
                    detail_index: 0,
                });
            }
            Event::End(e) if e.name().as_ref() == b"track" => {
                track_stack.pop();
            }
            Event::Empty(e) if e.name().as_ref() == b"table" => {
                table_index += 1;
                let schema = attr(&e, b"schema")
                    .or_else(|| attr(&e, b"schema-name"))
                    .or_else(|| attr(&e, b"name"));
                if let Some(schema_name) = schema.clone() {
                    let idx = table_index;
                    schemas.push(SchemaRef {
                        run: current_run.clone(),
                        table_index: idx,
                        schema_name,
                        name: attr(&e, b"name"),
                        documentation: attr(&e, b"documentation")
                            .or_else(|| attr(&e, b"description")),
                        suggested_xpath: xpath_for(&current_run, idx, schema.as_deref()),
                    });
                }
            }
            Event::Start(e) | Event::Empty(e) if e.name().as_ref() == b"detail" => {
                if let Some(track) = track_stack.last_mut() {
                    track.detail_index += 1;
                    if attr(&e, b"kind").as_deref() == Some("table") {
                        let detail_name = attr(&e, b"name")
                            .unwrap_or_else(|| format!("Detail {}", track.detail_index));
                        schemas.push(SchemaRef {
                            run: current_run.clone(),
                            table_index: synthetic_detail_index(track.index, track.detail_index),
                            schema_name: synthetic_detail_schema(&track.name, &detail_name),
                            name: Some(format!("{} / {}", track.name, detail_name)),
                            documentation: Some("Track detail table".to_string()),
                            suggested_xpath: track_detail_xpath(
                                &current_run,
                                &track.name,
                                &detail_name,
                            ),
                        });
                    }
                }
            }
            Event::Start(e) | Event::Empty(e) if e.name().as_ref() == b"schema" => {
                let schema_name = attr(&e, b"name")
                    .or_else(|| attr(&e, b"id"))
                    .or_else(|| attr(&e, b"schema"));
                if let Some(schema_name) = schema_name {
                    let table_context = table_stack.last().cloned().unwrap_or(TableContext {
                        index: table_index.max(1),
                        schema: None,
                        name: None,
                        documentation: None,
                    });
                    if table_context.schema.as_deref() != Some(schema_name.as_str()) {
                        schemas.push(SchemaRef {
                            run: current_run.clone(),
                            table_index: table_context.index,
                            schema_name,
                            name: attr(&e, b"name").or(table_context.name),
                            documentation: attr(&e, b"documentation")
                                .or_else(|| attr(&e, b"description"))
                                .or(table_context.documentation),
                            suggested_xpath: xpath_for(
                                &current_run,
                                table_context.index,
                                table_context.schema.as_deref(),
                            ),
                        });
                    }
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }

    if runs.is_empty() {
        runs.push(RunRef {
            number: "1".to_string(),
            name: None,
            target_name: None,
            target_pid: None,
        });
    }

    schemas.sort_by(|a, b| {
        a.run
            .cmp(&b.run)
            .then(a.table_index.cmp(&b.table_index))
            .then(a.schema_name.cmp(&b.schema_name))
    });
    schemas.dedup_by(|a, b| {
        a.run == b.run && a.table_index == b.table_index && a.schema_name == b.schema_name
    });

    Ok(Toc {
        runs,
        schemas,
        template_name: (!template_name.is_empty()).then_some(template_name),
    })
}

pub fn xpath_for(run: &str, table_index: usize, schema: Option<&str>) -> String {
    if let Some(schema) = schema {
        if !schema.is_empty() {
            return format!(
                "/trace-toc/run[@number={}]/data/table[@schema={}]",
                xpath_literal(run),
                xpath_literal(schema)
            );
        }
    }

    format!(
        "/trace-toc/run[@number={}]/data/table[{}]",
        xpath_literal(run),
        table_index
    )
}

fn synthetic_detail_index(track_index: usize, detail_index: usize) -> usize {
    10_000 + track_index * 100 + detail_index
}

fn synthetic_detail_schema(track_name: &str, detail_name: &str) -> String {
    format!("{}.{}", slug(track_name), slug(detail_name))
}

fn track_detail_xpath(run: &str, track_name: &str, detail_name: &str) -> String {
    format!(
        "/trace-toc/run[@number={}]/tracks/track[@name={}]/details/detail[@name={}]",
        xpath_literal(run),
        xpath_literal(track_name),
        xpath_literal(detail_name)
    )
}

fn slug(value: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for c in value.chars() {
        if c.is_ascii_alphanumeric() {
            out.extend(c.to_lowercase());
            last_dash = false;
        } else if !last_dash {
            out.push('-');
            last_dash = true;
        }
    }
    out.trim_matches('-').to_string()
}

fn xpath_literal(input: &str) -> String {
    if !input.contains('\'') {
        return format!("'{}'", input);
    }
    if !input.contains('"') {
        return format!("\"{}\"", input);
    }

    let mut parts = Vec::new();
    for (index, part) in input.split('\'').enumerate() {
        if index > 0 {
            parts.push("\"'\"".to_string());
        }
        if !part.is_empty() {
            parts.push(format!("'{}'", part));
        }
    }
    format!("concat({})", parts.join(","))
}

fn attr(e: &BytesStart<'_>, key: &[u8]) -> Option<String> {
    for attr in e.attributes().with_checks(false).flatten() {
        if attr.key.as_ref() == key {
            return Some(
                attr.unescape_value()
                    .map(|value| value.into_owned())
                    .unwrap_or_else(|_| String::from_utf8_lossy(attr.value.as_ref()).into_owned()),
            );
        }
    }
    None
}

pub fn schema_matches(schema_name: &str, name: Option<&str>, needles: &[&str]) -> bool {
    if needles.is_empty() {
        return true;
    }
    let haystack = format!(
        "{} {}",
        schema_name.to_ascii_lowercase(),
        name.unwrap_or("").to_ascii_lowercase()
    );
    needles.iter().any(|needle| haystack.contains(needle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_table_schema_toc() {
        let xml = br#"
        <trace-toc>
          <run number="1" name="Run 1">
            <data>
              <table schema="cpu-profile" name="CPU Profile"/>
              <table schema="os-log"/>
            </data>
          </run>
        </trace-toc>"#;
        let toc = parse_toc(xml).unwrap();
        assert_eq!(toc.schemas.len(), 2);
        assert_eq!(toc.schemas[0].schema_name, "cpu-profile");
        assert!(toc.schemas[0].suggested_xpath.contains("cpu-profile"));
    }

    #[test]
    fn parses_track_detail_tables() {
        let xml = br#"
        <trace-toc>
          <run number="1">
            <tracks>
              <track name="Allocations">
                <details>
                  <detail name="Statistics" kind="table"/>
                </details>
              </track>
            </tracks>
          </run>
        </trace-toc>"#;
        let toc = parse_toc(xml).unwrap();
        assert_eq!(toc.schemas[0].schema_name, "allocations.statistics");
        assert!(toc.schemas[0].suggested_xpath.contains("Allocations"));
    }

    #[test]
    fn xpath_literals_handle_quotes() {
        assert_eq!(
            xpath_for("1", 1, Some("user's-schema")),
            "/trace-toc/run[@number='1']/data/table[@schema=\"user's-schema\"]"
        );
        let both = xpath_literal("a'b\"c");
        assert!(both.starts_with("concat("));
        assert!(both.contains("\"'\""));
    }
}
