use std::io::Write;
use std::sync::{OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

static SECRETS: OnceLock<RwLock<Vec<String>>> = OnceLock::new();

fn secret_store() -> &'static RwLock<Vec<String>> {
    SECRETS.get_or_init(|| RwLock::new(Vec::new()))
}

pub fn register_secret(secret: &str) {
    let trimmed = secret.trim();
    if trimmed.is_empty() {
        return;
    }
    if let Ok(mut guard) = secret_store().write() {
        if !guard.iter().any(|existing| existing == trimmed) {
            guard.push(trimmed.to_string());
            // Replace longer secrets first so partial overlaps cannot leak suffixes.
            guard.sort_by_key(|b| std::cmp::Reverse(b.len()));
        }
    }
}

pub fn sanitize(input: &str) -> String {
    let mut out = input.to_string();
    if let Ok(guard) = secret_store().read() {
        for secret in guard.iter() {
            if !secret.is_empty() && out.contains(secret) {
                out = out.replace(secret, "[REDACTED]");
            }
        }
    }
    out = scrub_bearer(&out);
    out = scrub_bot_paths(&out);
    scrub_token_patterns(&out)
}

fn scrub_bearer(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find("Bearer ") {
        result.push_str(&rest[..idx]);
        result.push_str("Bearer [REDACTED]");
        let after = &rest[idx + "Bearer ".len()..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ')'))
            .unwrap_or(after.len());
        rest = &after[end..];
    }
    result.push_str(rest);
    result
}

fn scrub_bot_paths(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = rest.find("/bot") {
        let after_prefix = &rest[idx + 4..];
        let seg_end = after_prefix
            .find(|c: char| c == '/' || c.is_whitespace() || matches!(c, '?' | '"' | '\''))
            .unwrap_or(after_prefix.len());
        let segment = &after_prefix[..seg_end];
        // Redact `/bot<cred_or_token>` while leaving `/bots/<name>` untouched.
        if !segment.is_empty() && segment != "s" {
            result.push_str(&rest[..idx]);
            result.push_str("/bot[REDACTED]");
            rest = &after_prefix[seg_end..];
        } else {
            result.push_str(&rest[..idx + 4]);
            rest = after_prefix;
        }
    }
    result.push_str(rest);
    result
}

fn scrub_token_patterns(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut last_copied = 0;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric()) {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            let digits_len = i - start;
            if digits_len >= 4 && i < bytes.len() && bytes[i] == b':' {
                let secret_start = i + 1;
                let mut j = secret_start;
                while j < bytes.len()
                    && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'-')
                {
                    j += 1;
                }
                if j - secret_start >= 6 {
                    out.push_str(&input[last_copied..start]);
                    out.push_str("[REDACTED_TOKEN]");
                    last_copied = j;
                    i = j;
                    continue;
                }
            }
            continue;
        }
        i += 1;
    }
    out.push_str(&input[last_copied..]);
    out
}

fn format_utc_timestamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let mut tm: libc::tm = unsafe { std::mem::zeroed() };
    let time_t = secs as libc::time_t;
    unsafe {
        libc::localtime_r(&time_t, &mut tm);
    }
    format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
        tm.tm_year + 1900,
        tm.tm_mon + 1,
        tm.tm_mday,
        tm.tm_hour,
        tm.tm_min,
        tm.tm_sec
    )
}

pub fn log(level: &str, msg: &str) {
    let clean = sanitize(msg);
    let line = format!("{} {} {}\n", format_utc_timestamp(), level, clean);
    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(line.as_bytes());
}

pub fn info(msg: &str) {
    log("INFO", msg);
}

pub fn warn(msg: &str) {
    log("WARNING", msg);
}

pub fn error(msg: &str) {
    log("ERROR", msg);
}
