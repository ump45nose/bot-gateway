use serde_json::Value;
use url::Url;

use crate::config::{AppMode, BindingConfig, Config};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteContext {
    pub user: Option<i64>,
    pub chat: Option<String>,
    pub thread: i64,
    pub message_id: Option<i64>,
    pub reply_message_id: Option<i64>,
    pub text: String,
    pub data: String,
    pub callback_id: Option<String>,
}

pub trait RouterStore {
    fn bot_identity(&self, bot: &str) -> Option<String>;
    fn owner(&self, bot: &str, chat: &str, message_id: i64) -> Option<String>;
    fn conversation(&self, bot: &str, ctx: &RouteContext) -> Option<String>;
}

pub fn matches_url_host(text: &str, hosts: &[String]) -> bool {
    if hosts.is_empty() || text.is_empty() {
        return false;
    }
    let Some(token) = text.split_whitespace().next() else {
        return false;
    };
    let after_scheme = if let Some(rest) = token.strip_prefix("http://") {
        rest
    } else if let Some(rest) = token.strip_prefix("https://") {
        rest
    } else {
        return false;
    };

    // Reject any userinfo (`user@`, `@`, `:pass@`), matching Python `username is None and password is None`.
    let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        return false;
    }
    let raw_path_present = match after_scheme.find(['/', '?', '#']) {
        Some(idx) if after_scheme.as_bytes()[idx] == b'/' => {
            let path_part = after_scheme[idx..].split(['?', '#']).next().unwrap_or("");
            !path_part.is_empty() && path_part != "/"
        }
        _ => false,
    };
    if !raw_path_present {
        return false;
    }

    let Ok(parsed) = Url::parse(token) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https")
        || !parsed.username().is_empty()
        || parsed.password().is_some()
    {
        return false;
    }
    let host_lower = parsed.host_str().unwrap_or("").to_lowercase();
    hosts.iter().any(|h| h == &host_lower) && !parsed.path().is_empty() && parsed.path() != "/"
}

pub fn is_telegram_link_fullmatch(text: &str) -> bool {
    if let Some(rest) = text.strip_prefix('@') {
        let bytes = rest.as_bytes();
        if !(4..=32).contains(&bytes.len()) || !bytes[0].is_ascii_alphabetic() {
            return false;
        }
        return bytes[1..]
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_');
    }
    let rest = text
        .strip_prefix("https://")
        .or_else(|| text.strip_prefix("http://"))
        .unwrap_or(text);
    let tail = if let Some(t) = rest.strip_prefix("t.me/") {
        t
    } else if let Some(t) = rest.strip_prefix("telegram.me/") {
        t
    } else {
        return false;
    };
    !tail.is_empty() && !tail.chars().any(char::is_whitespace)
}

pub fn is_date_ranges_fullmatch(text: &str) -> bool {
    if text.len() < 21 {
        return false;
    }
    let bytes = text.as_bytes();
    if !is_yyyy_mm_dd(&bytes[..10]) || !is_yyyy_mm_dd(&bytes[bytes.len() - 10..]) {
        return false;
    }
    let mid = &text[10..text.len() - 10];
    !mid.is_empty() && mid.chars().all(char::is_whitespace)
}

fn is_yyyy_mm_dd(b: &[u8]) -> bool {
    b.len() == 10
        && b[0].is_ascii_digit()
        && b[1].is_ascii_digit()
        && b[2].is_ascii_digit()
        && b[3].is_ascii_digit()
        && b[4] == b'-'
        && b[5].is_ascii_digit()
        && b[6].is_ascii_digit()
        && b[7] == b'-'
        && b[8].is_ascii_digit()
        && b[9].is_ascii_digit()
}

fn json_id_to_string(v: &Value) -> Option<String> {
    if let Some(i) = v.as_i64() {
        Some(i.to_string())
    } else {
        v.as_str().map(str::to_string)
    }
}

pub fn context(update: &Value) -> RouteContext {
    let callback = update.get("callback_query").filter(|v| v.is_object());
    let message = if let Some(cb) = callback {
        cb.get("message").filter(|v| v.is_object())
    } else {
        update.get("message").filter(|v| v.is_object())
    };
    let sender = if let Some(cb) = callback {
        cb.get("from").filter(|v| v.is_object())
    } else {
        message.and_then(|m| m.get("from")).filter(|v| v.is_object())
    };

    let user = sender.and_then(|s| s.get("id")).and_then(Value::as_i64);
    let chat = message
        .and_then(|m| m.get("chat"))
        .filter(|v| v.is_object())
        .and_then(|c| c.get("id"))
        .and_then(json_id_to_string);
    let thread = message
        .and_then(|m| m.get("message_thread_id"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let message_id = message
        .and_then(|m| m.get("message_id"))
        .and_then(Value::as_i64);
    let reply_message_id = message
        .and_then(|m| m.get("reply_to_message"))
        .filter(|v| v.is_object())
        .and_then(|r| r.get("message_id"))
        .and_then(Value::as_i64);
    let text = message
        .and_then(|m| m.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let data = callback
        .and_then(|cb| cb.get("data"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let callback_id = callback
        .and_then(|cb| cb.get("id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    RouteContext {
        user,
        chat,
        thread,
        message_id,
        reply_message_id,
        text,
        data,
        callback_id,
    }
}

pub fn choose(
    cfg: &Config,
    store: &dyn RouterStore,
    bot: &str,
    update: &Value,
) -> (Option<String>, &'static str, RouteContext) {
    let ctx = context(update);
    let Some(bot_cfg) = cfg.bots.get(bot) else {
        return (None, "forbidden_user", ctx);
    };
    let (Some(user), Some(chat)) = (ctx.user, ctx.chat.as_deref()) else {
        return (None, "forbidden_user", ctx);
    };
    if !bot_cfg.allowed_users.contains(&user) {
        return (None, "forbidden_user", ctx);
    }

    let configured: Vec<&BindingConfig> = cfg
        .bindings
        .values()
        .filter(|b| b.bot == bot && cfg.apps[&b.app].mode != AppMode::Send)
        .collect();
    let candidates: Vec<&BindingConfig> = configured
        .iter()
        .copied()
        .filter(|b| {
            b.allowed_users.contains(&user) && b.allowed_chats.iter().any(|c| c == chat)
        })
        .collect();
    let is_candidate = |name: &str| candidates.iter().any(|b| b.name == name);

    if ctx.callback_id.is_some() {
        if let Some(mid) = ctx.message_id {
            if let Some(owner) = store.owner(bot, chat, mid) {
                if is_candidate(&owner) {
                    return (Some(owner), "message_owner", ctx);
                } else {
                    return (None, "forbidden_binding", ctx);
                }
            }
        }
        let matches: Vec<&BindingConfig> = configured
            .iter()
            .copied()
            .filter(|b| {
                b.callback_values.contains(&ctx.data)
                    || b.callback_prefixes
                        .iter()
                        .any(|prefix| ctx.data.starts_with(prefix))
            })
            .collect();
        if !matches.is_empty() {
            let allowed: Vec<&BindingConfig> = matches
                .into_iter()
                .filter(|b| is_candidate(&b.name))
                .collect();
            return single(&allowed, "callback_route", ctx);
        }
    } else if ctx.text.starts_with('/') {
        let first_token = ctx.text.split_whitespace().next().unwrap_or("");
        let (cmd_token, mention_opt) = match first_token.split_once('@') {
            Some((c, m)) => (c, Some(m)),
            None => (first_token, None),
        };
        if let Some(mention) = mention_opt {
            if let Some(identity_raw) = store.bot_identity(bot) {
                if !identity_raw.is_empty() {
                    let bot_username = serde_json::from_str::<Value>(&identity_raw)
                        .ok()
                        .and_then(|v| {
                            v.get("username")
                                .and_then(Value::as_str)
                                .map(str::to_string)
                        })
                        .unwrap_or_default();
                    if mention.to_lowercase() != bot_username.to_lowercase() {
                        return (None, "other_bot_command", ctx);
                    }
                }
            }
        }
        let bare_cmd = &cmd_token[1..];
        let ns_matches: Vec<&BindingConfig> = configured
            .iter()
            .copied()
            .filter(|b| {
                !b.command_prefix.is_empty()
                    && bare_cmd
                        .strip_prefix(&b.command_prefix)
                        .is_some_and(|rest| rest.starts_with('_'))
            })
            .collect();
        if !ns_matches.is_empty() {
            let allowed: Vec<&BindingConfig> = ns_matches
                .into_iter()
                .filter(|b| is_candidate(&b.name))
                .collect();
            return single(&allowed, "command_namespace", ctx);
        }
        let cmd_matches: Vec<&BindingConfig> = configured
            .iter()
            .copied()
            .filter(|b| {
                b.commands.iter().any(|c| c == bare_cmd)
                    || b.menu.iter().any(|m| m.command == bare_cmd)
            })
            .collect();
        if !cmd_matches.is_empty() {
            let allowed: Vec<&BindingConfig> = cmd_matches
                .into_iter()
                .filter(|b| is_candidate(&b.name))
                .collect();
            return single(&allowed, "command_route", ctx);
        }
    } else {
        let content_matches: Vec<&BindingConfig> = configured
            .iter()
            .copied()
            .filter(|b| {
                (b.telegram_links && is_telegram_link_fullmatch(&ctx.text))
                    || (b.date_ranges && is_date_ranges_fullmatch(&ctx.text))
                    || matches_url_host(&ctx.text, &b.url_hosts)
            })
            .collect();
        if !content_matches.is_empty() {
            let allowed: Vec<&BindingConfig> = content_matches
                .into_iter()
                .filter(|b| is_candidate(&b.name))
                .collect();
            return single(&allowed, "content_route", ctx);
        }
    }

    if let Some(reply_id) = ctx.reply_message_id.filter(|&id| id != 0) {
        if let Some(owner) = store.owner(bot, chat, reply_id) {
            if is_candidate(&owner) {
                return (Some(owner), "reply_route", ctx);
            }
        }
    }

    if let Some(owner) = store.conversation(bot, &ctx) {
        if is_candidate(&owner) {
            return (Some(owner), "conversation_route", ctx);
        }
    }

    let topic_matches: Vec<&BindingConfig> = candidates
        .iter()
        .copied()
        .filter(|b| {
            b.topics
                .iter()
                .any(|t| t.chat_id == chat && t.thread_id == ctx.thread)
        })
        .collect();
    if !topic_matches.is_empty() {
        return single(&topic_matches, "topic_route", ctx);
    }

    let default_matches: Vec<&BindingConfig> =
        candidates.into_iter().filter(|b| b.default).collect();
    single(&default_matches, "default_route", ctx)
}

fn single(
    bindings: &[&BindingConfig],
    reason: &'static str,
    ctx: RouteContext,
) -> (Option<String>, &'static str, RouteContext) {
    if bindings.len() == 1 {
        (Some(bindings[0].name.clone()), reason, ctx)
    } else if !bindings.is_empty() {
        (None, "ambiguous_route", ctx)
    } else {
        (None, "no_route", ctx)
    }
}
