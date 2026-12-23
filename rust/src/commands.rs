use serde_json::Value;

pub fn public_name(command_prefix: &str, name: &str) -> String {
    if command_prefix.is_empty() {
        name.to_string()
    } else {
        format!("{command_prefix}_{name}")
    }
}

pub fn application_update(command_prefix: &str, update: &Value) -> Value {
    if command_prefix.is_empty() {
        return update.clone();
    }
    let Some(text) = update
        .get("message")
        .and_then(|m| m.get("text"))
        .and_then(Value::as_str)
    else {
        return update.clone();
    };

    let Some(match_end) = match_namespaced_command(command_prefix, text) else {
        return update.clone();
    };

    let removed = command_prefix.len() + 1;
    let mut result = update.clone();
    if let Some(message) = result.get_mut("message").and_then(Value::as_object_mut) {
        let rewritten = format!("/{}", &text[removed + 1..]);
        message.insert("text".to_string(), Value::String(rewritten));
        if let Some(entities) = message.get_mut("entities").and_then(Value::as_array_mut) {
            let removed_i64 = removed as i64;
            let match_end_i64 = match_end as i64;
            for entity in entities.iter_mut() {
                let Some(obj) = entity.as_object_mut() else {
                    continue;
                };
                let is_cmd_at_zero = obj.get("type").and_then(Value::as_str) == Some("bot_command")
                    && obj.get("offset").and_then(Value::as_i64) == Some(0);
                if is_cmd_at_zero {
                    if let Some(len) = obj.get("length").and_then(Value::as_i64) {
                        obj.insert("length".to_string(), Value::from(len - removed_i64));
                    }
                } else {
                    let offset = obj.get("offset").and_then(Value::as_i64).unwrap_or(0);
                    if offset >= match_end_i64 {
                        obj.insert("offset".to_string(), Value::from(offset - removed_i64));
                    }
                }
            }
        }
    }
    result
}

fn match_namespaced_command(prefix: &str, text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'/') {
        return None;
    }
    let after_slash = &text[1..];
    if !after_slash.starts_with(prefix) {
        return None;
    }
    let after_prefix = &after_slash[prefix.len()..];
    if !after_prefix.starts_with('_') {
        return None;
    }
    let cmd_part = &after_prefix[1..];
    let cmd_bytes = cmd_part.as_bytes();
    let mut cmd_len = 0;
    while cmd_len < cmd_bytes.len() {
        let b = cmd_bytes[cmd_len];
        if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' {
            cmd_len += 1;
        } else {
            break;
        }
    }
    if cmd_len == 0 {
        return None;
    }
    let rest = &cmd_part[cmd_len..];
    let boundary_ok = match rest.chars().next() {
        None => true,
        Some('@') => true,
        Some(c) if c.is_whitespace() => true,
        _ => false,
    };
    if boundary_ok {
        Some(1 + prefix.len() + 1 + cmd_len)
    } else {
        None
    }
}
