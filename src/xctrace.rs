use anyhow::{bail, Context, Result};
use std::env;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
use tempfile::{Builder, TempDir};

pub fn xcrun_path() -> Option<PathBuf> {
    which_in_path("xcrun")
}

pub fn xctrace_path() -> Result<String> {
    let output = Command::new("xcrun")
        .arg("--find")
        .arg("xctrace")
        .output()
        .context("failed to launch xcrun --find xctrace")?;

    if !output.status.success() {
        bail!(
            "xcrun --find xctrace failed: {}",
            compact_stderr(&output.stderr)
        );
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub fn xcode_version() -> Result<String> {
    let output = Command::new("xcodebuild")
        .arg("-version")
        .output()
        .context("failed to launch xcodebuild -version")?;

    if !output.status.success() {
        bail!(
            "xcodebuild -version failed: {}",
            compact_stderr(&output.stderr)
        );
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub fn xctrace_version() -> Result<String> {
    let output = Command::new("xcrun")
        .arg("xctrace")
        .arg("version")
        .output()
        .context("failed to launch xcrun xctrace version")?;

    if !output.status.success() {
        return Ok(format!(
            "unknown ({})",
            compact_stderr(&output.stderr).replace('\n', " ")
        ));
    }

    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

pub fn export_toc(trace: &Path) -> Result<Vec<u8>> {
    let t = std::time::Instant::now();
    let cache_path = toc_cache_path(trace);
    if let Some(path) = cache_path.as_ref() {
        if let Ok(cached) = fs::read(path) {
            if looks_like_xml(&cached, b"<trace-toc") {
                if std::env::var_os("AITRACE_PROFILE").is_some() {
                    eprintln!("[prof] export_toc cache hit: {:?}", t.elapsed());
                }
                return Ok(cached);
            }
        }
    }
    if std::env::var_os("AITRACE_PROFILE").is_some() {
        eprintln!("[prof] export_toc cache MISS");
    }

    let output = run_export_toc(trace)?;
    if output.status.success() || looks_like_xml(&output.stdout, b"<trace-toc") {
        store_toc_cache(cache_path.as_deref(), &output.stdout);
        return Ok(output.stdout);
    }

    let staged = stage_trace(trace)?;
    let staged_trace = staged.path().join("input.trace");
    let retry = run_export_toc(&staged_trace)?;
    if retry.status.success() || looks_like_xml(&retry.stdout, b"<trace-toc") {
        store_toc_cache(cache_path.as_deref(), &retry.stdout);
        return Ok(retry.stdout);
    }

    bail!(
        "{}",
        append_run_issues(
            trace,
            format!(
                "xctrace export --toc failed: {}",
                compact_failure(&retry.status, &retry.stderr)
            )
        )
    );
}

fn toc_cache_path(trace: &Path) -> Option<PathBuf> {
    if env::var_os("AITRACE_DISABLE_TOC_CACHE").is_some() {
        return None;
    }
    let fingerprint = crate::cache::trace_fingerprint(trace, "").ok()?;
    let path_key = crate::cache::trace_path_key(trace);
    Some(crate::cache::cache_dir().join(format!("{path_key}-{fingerprint}.toc")))
}

fn store_toc_cache(path: Option<&Path>, xml: &[u8]) {
    let Some(path) = path else { return };
    if let Some(parent) = path.parent() {
        if fs::create_dir_all(parent).is_ok() {
            let tmp = parent.join(format!(
                ".{}.tmp",
                path.file_name().and_then(|n| n.to_str()).unwrap_or("toc")
            ));
            if fs::write(&tmp, xml).is_ok() {
                let _ = fs::rename(&tmp, path);
            }
        }
    }
}

fn run_export_toc(trace: &Path) -> Result<std::process::Output> {
    let tmp = Builder::new()
        .prefix("aitrace-xctrace-")
        .tempdir()
        .context("failed to create temporary directory for xctrace")?;

    let output = Command::new("xcrun")
        .env("TMPDIR", tmp.path())
        .arg("xctrace")
        .arg("export")
        .arg("--quiet")
        .arg("--input")
        .arg(trace)
        .arg("--toc")
        .output()
        .with_context(|| {
            format!(
                "failed to launch xcrun xctrace export --toc for {}",
                trace.display()
            )
        })?;

    Ok(output)
}

pub fn export_xpath(trace: &Path, xpath: &str) -> Result<Vec<u8>> {
    let (status, xml, stderr) = run_export_xpath(trace, xpath)?;
    if status.success() || looks_like_xml(&xml, b"<trace-query-result") {
        return Ok(xml);
    }

    if String::from_utf8_lossy(&stderr).contains("xctrace export timed out") {
        bail!("xctrace export --xpath timed out");
    }

    let staged = stage_trace(trace)?;
    let staged_trace = staged.path().join("input.trace");
    let (retry_status, retry_xml, retry_stderr) = run_export_xpath(&staged_trace, xpath)?;
    if retry_status.success() || looks_like_xml(&retry_xml, b"<trace-query-result") {
        return Ok(retry_xml);
    }

    let stderr = if retry_stderr.is_empty() {
        stderr
    } else {
        retry_stderr
    };
    bail!(
        "{}",
        append_run_issues(
            trace,
            format!(
                "xctrace export --xpath failed: {}",
                compact_failure(&retry_status, &stderr)
            )
        )
    );
}

fn run_export_xpath(trace: &Path, xpath: &str) -> Result<(ExitStatus, Vec<u8>, Vec<u8>)> {
    let tmp = Builder::new()
        .prefix("aitrace-xctrace-")
        .tempdir()
        .context("failed to create temporary directory for xctrace")?;
    let out_path = tmp.path().join("export.xml");
    let err_path = tmp.path().join("export.stderr");
    let stdout = File::create(&out_path)
        .with_context(|| format!("failed to create {}", out_path.display()))?;
    let stderr_file = File::create(&err_path)
        .with_context(|| format!("failed to create {}", err_path.display()))?;

    let mut child = Command::new("xcrun")
        .env("TMPDIR", tmp.path())
        .arg("xctrace")
        .arg("export")
        .arg("--quiet")
        .arg("--input")
        .arg(trace)
        .arg("--xpath")
        .arg(xpath)
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr_file))
        .spawn()
        .with_context(|| {
            format!(
                "failed to launch xcrun xctrace export --xpath for {}",
                trace.display()
            )
        })?;

    let timeout = export_timeout();
    let max_bytes = export_output_cap_bytes();
    let started = Instant::now();
    let mut truncated = false;
    let status = loop {
        if let Some(status) = child
            .try_wait()
            .context("failed to wait for xcrun xctrace export --xpath")?
        {
            break status;
        }
        let output_len = fs::metadata(&out_path).map(|meta| meta.len()).unwrap_or(0);
        if output_len > max_bytes {
            truncated = true;
            let _ = child.kill();
            break child
                .wait()
                .context("failed to reap output-capped xctrace export")?;
        }
        if started.elapsed() >= timeout {
            let _ = child.kill();
            let status = child
                .wait()
                .context("failed to reap timed-out xctrace export")?;
            let mut stderr = fs::read(&err_path).unwrap_or_default();
            if !stderr.is_empty() && !stderr.ends_with(b"\n") {
                stderr.push(b'\n');
            }
            stderr.extend(
                format!("xctrace export timed out after {}s", timeout.as_secs()).into_bytes(),
            );
            return Ok((status, Vec::new(), stderr));
        }
        std::thread::sleep(Duration::from_millis(3));
    };

    let mut xml = if out_path.exists() {
        use std::io::Read;
        let file = File::open(&out_path)
            .with_context(|| format!("failed to open {}", out_path.display()))?;
        let mut buf = Vec::new();
        file.take(max_bytes)
            .read_to_end(&mut buf)
            .with_context(|| format!("failed to read {}", out_path.display()))?;
        buf
    } else {
        Vec::new()
    };
    if truncated {
        if let Some(pos) = xml
            .windows(b"</row>".len())
            .rposition(|window| window == b"</row>")
        {
            xml.truncate(pos + b"</row>".len());
        }
    }
    let mut stderr = fs::read(&err_path).unwrap_or_default();
    if truncated {
        if !stderr.is_empty() && !stderr.ends_with(b"\n") {
            stderr.push(b'\n');
        }
        stderr.extend(format!("xctrace export capped after {} bytes", max_bytes).into_bytes());
    }
    Ok((status, xml, stderr))
}

fn export_output_cap_bytes() -> u64 {
    env::var("AITRACE_XCTRACE_EXPORT_MAX_BYTES")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|bytes| *bytes >= 1024 * 1024)
        .unwrap_or(16 * 1024 * 1024)
}
fn export_timeout() -> Duration {
    let secs = std::env::var("AITRACE_XCTRACE_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .unwrap_or(20);
    Duration::from_secs(secs)
}

pub fn run_issue_messages(trace: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(trace) else {
        return Vec::new();
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() || !path.extension().is_some_and(|ext| ext == "run") {
            continue;
        }
        let db = path.join("RunIssues.storedata");
        if !db.is_file() {
            continue;
        }
        if let Ok(conn) = rusqlite::Connection::open(&db) {
            if let Ok(mut stmt) =
                conn.prepare("SELECT ZMESSAGE FROM ZISSUE WHERE ZMESSAGE IS NOT NULL LIMIT 3")
            {
                if let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0)) {
                    let messages = rows
                        .flatten()
                        .filter(|message| !message.contains("Data stream: Time Mapping"))
                        .collect::<Vec<_>>();
                    if !messages.is_empty() {
                        return messages;
                    }
                }
            }
        }
    }
    Vec::new()
}

fn append_run_issues(trace: &Path, message: String) -> String {
    let issues = run_issue_messages(trace);
    if issues.is_empty() {
        message
    } else {
        format!("{message}; run issues: {}", issues.join(" | "))
    }
}

pub fn compact_stderr(stderr: &[u8]) -> String {
    let text = String::from_utf8_lossy(stderr);
    let mut lines = Vec::new();

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        if line.contains("First throw call stack")
            || line.contains("Last Exception Backtrace")
            || line.starts_with('(')
        {
            break;
        }

        lines.push(line.to_string());
        if lines.len() >= 6 {
            break;
        }
    }

    if lines.is_empty() {
        "no stderr".to_string()
    } else {
        lines.join(" | ")
    }
}

pub fn which_in_path(bin: &str) -> Option<PathBuf> {
    let path = env::var_os("PATH")?;
    for dir in env::split_paths(&path) {
        let candidate = dir.join(bin);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn compact_failure(status: &ExitStatus, stderr: &[u8]) -> String {
    let compact = compact_stderr(stderr);
    if compact == "no stderr" {
        format!("{status}; no stderr")
    } else {
        format!("{status}; {compact}")
    }
}

fn looks_like_xml(bytes: &[u8], marker: &[u8]) -> bool {
    !bytes.is_empty() && bytes.windows(marker.len()).any(|window| window == marker)
}

fn stage_trace(trace: &Path) -> Result<TempDir> {
    let stage = Builder::new()
        .prefix("aitrace-xctrace-input-")
        .tempdir()
        .context("failed to create temporary trace staging directory")?;
    let dst = stage.path().join("input.trace");
    copy_path(trace, &dst).with_context(|| format!("failed to stage trace {}", trace.display()))?;
    Ok(stage)
}

fn copy_path(src: &Path, dst: &Path) -> Result<()> {
    let meta =
        fs::symlink_metadata(src).with_context(|| format!("failed to stat {}", src.display()))?;
    if meta.is_dir() {
        fs::create_dir_all(dst).with_context(|| format!("failed to create {}", dst.display()))?;
        for entry in fs::read_dir(src)
            .with_context(|| format!("failed to read directory {}", src.display()))?
        {
            let entry = entry?;
            copy_path(&entry.path(), &dst.join(entry.file_name()))?;
        }
    } else if meta.file_type().is_symlink() {
        let target = fs::read_link(src)
            .with_context(|| format!("failed to read symlink {}", src.display()))?;
        let target = if target.is_absolute() {
            target
        } else {
            src.parent().unwrap_or_else(|| Path::new(".")).join(target)
        };
        copy_path(&target, dst)?;
    } else if meta.is_file() {
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        fs::copy(src, dst)
            .with_context(|| format!("failed to copy {} to {}", src.display(), dst.display()))?;
    }
    Ok(())
}
