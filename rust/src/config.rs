use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

use crate::commands::public_name;
use crate::logging::register_secret;

#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub state_dir: Option<PathBuf>,
    pub upstream_base: String,
    pub proxy: String,
    pub max_request_bytes: u64,
    pub admin_secret: String,
    pub bots: IndexMap<String, BotConfig>,
    pub apps: IndexMap<String, AppConfig>,
    pub bindings: IndexMap<String, BindingConfig>,
}

#[derive(Debug, Clone)]
pub struct BotConfig {
    pub name: String,
    pub id: i64,
    pub token: String,
    pub initially_active: bool,
    pub allowed_users: Vec<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppMode {
    Poll,
    Webhook,
    Send,
}

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub name: String,
    pub mode: AppMode,
    pub endpoint: Option<String>,
    pub webhook_secret: Option<String>,
    pub secret_header: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicRoute {
    pub chat_id: String,
    pub thread_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MenuCommand {
    pub command: String,
    pub description: String,
}

#[derive(Debug, Clone)]
pub struct BindingConfig {
    pub name: String,
    pub bot: String,
    pub app: String,
    pub credential: String,
    pub credential_hash: String,
    pub allowed_users: Vec<i64>,
    pub allowed_chats: Vec<String>,
    pub commands: Vec<String>,
    pub callback_values: Vec<String>,
    pub callback_prefixes: Vec<String>,
    pub conversation_callbacks: Vec<String>,
    pub url_hosts: Vec<String>,
    pub topics: Vec<TopicRoute>,
    pub menu: Vec<MenuCommand>,
    pub default: bool,
    pub telegram_links: bool,
    pub date_ranges: bool,
    pub command_prefix: String,
    pub capabilities: HashSet<String>,
    pub poll_limit: usize,
    pub infer_thread: String,
    pub ack_on_delivery: bool,
}

pub fn is_valid_name(s: &str) -> bool {
    let b = s.as_bytes();
    if b.is_empty() || b.len() > 64 || !b[0].is_ascii_lowercase() {
        return false;
    }
    b[1..]
        .iter()
        .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-')
}

pub fn is_valid_command(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 32
        && b.iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_')
}

pub fn is_valid_command_prefix(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 12
        && b[0].is_ascii_lowercase()
        && b[1..]
            .iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

pub fn is_valid_url_host(s: &str) -> bool {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.len() < 2 {
        return false;
    }
    for label in parts {
        let b = label.as_bytes();
        if b.is_empty() || b.len() > 63 {
            return false;
        }
        if !(b[0].is_ascii_lowercase() || b[0].is_ascii_digit()) {
            return false;
        }
        if !(b[b.len() - 1].is_ascii_lowercase() || b[b.len() - 1].is_ascii_digit()) {
            return false;
        }
        if !b
            .iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        {
            return false;
        }
    }
    true
}

fn is_valid_bot_token(s: &str) -> Option<i64> {
    let (id_part, secret_part) = s.split_once(':')?;
    let id_bytes = id_part.as_bytes();
    if id_bytes.is_empty()
        || !(b'1'..=b'9').contains(&id_bytes[0])
        || !id_bytes.iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let sec_bytes = secret_part.as_bytes();
    if sec_bytes.is_empty()
        || !sec_bytes
            .iter()
            .all(|&c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        return None;
    }
    id_part.parse::<i64>().ok()
}

fn is_valid_binding_credential(bot_id: i64, s: &str) -> bool {
    let expected_prefix = format!("{bot_id}:");
    let Some(secret_part) = s.strip_prefix(&expected_prefix) else {
        return false;
    };
    !secret_part.is_empty()
        && secret_part
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

pub fn validate_secret_value(raw: &str) -> Result<String, String> {
    let value = raw.trim();
    if value.is_empty() || value.chars().any(char::is_whitespace) {
        return Err("invalid secret file".to_string());
    }
    register_secret(value);
    Ok(value.to_string())
}

pub fn secret(path: &Path) -> Result<String, String> {
    let raw = fs::read_to_string(path).map_err(|_| "invalid secret file".to_string())?;
    validate_secret_value(&raw)
}

pub fn load(path: &Path) -> Result<Config, String> {
    let raw = fs::read_to_string(path).map_err(|e| format!("failed to read config: {e}"))?;
    load_with_secret_reader(&raw, |secret_path| secret(Path::new(secret_path)))
}

/// Extract target healthcheck URL from config (`host` and `port` only) without touching secret files.
pub fn healthcheck_url_from_config(path: &Path) -> Option<String> {
    let raw = fs::read_to_string(path).ok()?;
    let table: toml::Table = toml::from_str(&raw).ok()?;
    let host = table
        .get("host")
        .and_then(toml::Value::as_str)
        .unwrap_or("127.0.0.1");
    let port = table
        .get("port")
        .and_then(toml::Value::as_integer)
        .and_then(|v| u16::try_from(v).ok())
        .unwrap_or(18198);
    let connect_host = match host {
        "0.0.0.0" | "" => "127.0.0.1".to_string(),
        "::" | "[::]" => "[::1]".to_string(),
        h if h.contains(':') && !h.starts_with('[') => format!("[{h}]"),
        h => h.to_string(),
    };
    Some(format!("http://{connect_host}:{port}/health"))
}

pub fn load_with_secret_reader<F>(raw_toml: &str, mut read_secret: F) -> Result<Config, String>
where
    F: FnMut(&str) -> Result<String, String>,
{
    let root: toml::Table =
        toml::from_str(raw_toml).map_err(|e| format!("invalid toml config: {e}"))?;

    let host = match root.get("host") {
        Some(v) => v
            .as_str()
            .ok_or_else(|| "invalid host".to_string())?
            .to_string(),
        None => "127.0.0.1".to_string(),
    };
    let port = match root.get("port") {
        Some(v) => {
            let p = v.as_integer().ok_or_else(|| "invalid port".to_string())?;
            u16::try_from(p).map_err(|_| "invalid port".to_string())?
        }
        None => 18198,
    };
    let state_dir = match root.get("state_dir") {
        Some(v) => Some(PathBuf::from(
            v.as_str().ok_or_else(|| "invalid state_dir".to_string())?,
        )),
        None => None,
    };
    let upstream_base = match root.get("upstream_base") {
        Some(v) => v
            .as_str()
            .ok_or_else(|| "invalid upstream_base".to_string())?
            .to_string(),
        None => "https://api.telegram.org".to_string(),
    };
    let proxy = match root.get("proxy") {
        Some(v) => v
            .as_str()
            .ok_or_else(|| "invalid proxy".to_string())?
            .to_string(),
        None => String::new(),
    };
    let max_request_bytes = match root.get("max_request_bytes") {
        Some(v) => {
            let n = v
                .as_integer()
                .ok_or_else(|| "invalid max_request_bytes".to_string())?;
            u64::try_from(n).map_err(|_| "invalid max_request_bytes".to_string())?
        }
        None => 64 * 1024 * 1024,
    };

    let admin_token_file = root
        .get("admin_token_file")
        .and_then(toml::Value::as_str)
        .ok_or_else(|| "admin_token_file is required".to_string())?;
    let admin_secret = read_secret(admin_token_file)?;

    let bots_table = root.get("bots").and_then(toml::Value::as_table);
    let apps_table = root.get("apps").and_then(toml::Value::as_table);
    let (Some(bots_table), Some(apps_table)) = (bots_table, apps_table) else {
        return Err("bots and apps are required".to_string());
    };
    if bots_table.is_empty() || apps_table.is_empty() {
        return Err("bots and apps are required".to_string());
    }

    let mut real_tokens = HashSet::new();
    let mut real_ids = HashSet::new();
    let mut credentials = HashSet::new();
    let mut bots = IndexMap::new();

    for (name, val) in bots_table {
        if !is_valid_name(name) {
            return Err("invalid bot name".to_string());
        }
        let tbl = val
            .as_table()
            .ok_or_else(|| "invalid bot configuration".to_string())?;
        let token_file = tbl
            .get("token_file")
            .and_then(toml::Value::as_str)
            .ok_or_else(|| "token_file is required".to_string())?;
        let token = read_secret(token_file)?;
        let Some(bot_id) = is_valid_bot_token(&token) else {
            return Err("invalid or duplicate bot token".to_string());
        };
        if !real_tokens.insert(token.clone()) {
            return Err("invalid or duplicate bot token".to_string());
        }
        if !real_ids.insert(bot_id) {
            return Err("one receiver configuration per bot identity".to_string());
        }
        let initially_active = match tbl.get("initially_active") {
            Some(v) => v
                .as_bool()
                .ok_or_else(|| "invalid initially_active".to_string())?,
            None => false,
        };
        let allowed_users = match tbl.get("allowed_users") {
            Some(toml::Value::Array(arr)) if !arr.is_empty() => {
                let mut users = Vec::with_capacity(arr.len());
                for item in arr {
                    let Some(uid) = item.as_integer() else {
                        return Err("each bot needs allowed_users".to_string());
                    };
                    if uid <= 0 {
                        return Err("each bot needs allowed_users".to_string());
                    }
                    users.push(uid);
                }
                users
            }
            _ => return Err("each bot needs allowed_users".to_string()),
        };

        bots.insert(
            name.clone(),
            BotConfig {
                name: name.clone(),
                id: bot_id,
                token,
                initially_active,
                allowed_users,
            },
        );
    }

    let mut apps = IndexMap::new();
    for (name, val) in apps_table {
        if !is_valid_name(name) {
            return Err("invalid application".to_string());
        }
        let tbl = val
            .as_table()
            .ok_or_else(|| "invalid application".to_string())?;
        let mode = match tbl.get("mode").and_then(toml::Value::as_str) {
            Some("poll") => AppMode::Poll,
            Some("webhook") => AppMode::Webhook,
            Some("send") => AppMode::Send,
            _ => return Err("invalid application".to_string()),
        };
        let mut endpoint = None;
        let mut webhook_secret = None;
        let mut secret_header = "X-Telegram-Bot-Api-Secret-Token".to_string();

        if mode == AppMode::Webhook {
            let ep_str = tbl
                .get("endpoint")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "invalid webhook endpoint".to_string())?;
            let parsed = Url::parse(ep_str).map_err(|_| "invalid webhook endpoint".to_string())?;
            let authority_part = ep_str
                .split_once("://")
                .map(|(_, rest)| rest.split(['/', '?', '#']).next().unwrap_or(""))
                .unwrap_or("");
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().unwrap_or("").is_empty()
                || !parsed.username().is_empty()
                || authority_part.contains('@')
                || parsed.fragment().is_some_and(|f| !f.is_empty())
            {
                return Err("invalid webhook endpoint".to_string());
            }
            let secret_file = tbl
                .get("secret_file")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "secret_file is required".to_string())?;
            webhook_secret = Some(read_secret(secret_file)?);
            if let Some(h) = tbl.get("secret_header") {
                let hs = h
                    .as_str()
                    .ok_or_else(|| "invalid secret_header".to_string())?;
                http::header::HeaderName::from_bytes(hs.as_bytes())
                    .map_err(|_| "invalid secret_header".to_string())?;
                secret_header = hs.to_string();
            }
            endpoint = Some(ep_str.to_string());
        }

        apps.insert(
            name.clone(),
            AppConfig {
                name: name.clone(),
                mode,
                endpoint,
                webhook_secret,
                secret_header,
            },
        );
    }

    let mut bindings = IndexMap::new();
    if let Some(bindings_val) = root.get("bindings") {
        let bindings_arr = bindings_val
            .as_array()
            .ok_or_else(|| "invalid binding".to_string())?;
        for bval in bindings_arr {
            let tbl = bval
                .as_table()
                .ok_or_else(|| "invalid binding".to_string())?;
            let name = tbl
                .get("name")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "invalid binding".to_string())?;
            let bot = tbl
                .get("bot")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "invalid binding".to_string())?;
            let app = tbl
                .get("app")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "invalid binding".to_string())?;

            if !is_valid_name(name)
                || bindings.contains_key(name)
                || !bots.contains_key(bot)
                || !apps.contains_key(app)
            {
                return Err("invalid binding".to_string());
            }

            let credential_file = tbl
                .get("credential_file")
                .and_then(toml::Value::as_str)
                .ok_or_else(|| "credential_file is required".to_string())?;
            let credential = read_secret(credential_file)?;
            let bot_cfg = &bots[bot];
            if !is_valid_binding_credential(bot_cfg.id, &credential)
                || real_tokens.contains(&credential)
                || !credentials.insert(credential.clone())
            {
                return Err("binding needs a unique application credential".to_string());
            }
            let credential_hash = hex::encode(Sha256::digest(credential.as_bytes()));

            let allowed_users = match tbl.get("allowed_users") {
                Some(toml::Value::Array(arr)) => {
                    let mut list = Vec::with_capacity(arr.len());
                    for v in arr {
                        let uid = v
                            .as_integer()
                            .ok_or_else(|| "binding users must be allowed by the bot".to_string())?;
                        list.push(uid);
                    }
                    list
                }
                Some(_) => return Err("binding users must be allowed by the bot".to_string()),
                None => bot_cfg.allowed_users.clone(),
            };

            let bot_user_set: HashSet<i64> = bot_cfg.allowed_users.iter().copied().collect();
            if !allowed_users.iter().all(|u| bot_user_set.contains(u)) {
                return Err("binding users must be allowed by the bot".to_string());
            }

            let allowed_chats = match tbl.get("allowed_chats") {
                Some(toml::Value::Array(arr)) => {
                    let mut list = Vec::with_capacity(arr.len());
                    for v in arr {
                        list.push(toml_chat_id_to_string(v)?);
                    }
                    list
                }
                Some(_) => return Err("invalid allowed_chats".to_string()),
                None => allowed_users.iter().map(i64::to_string).collect(),
            };

            let commands = parse_string_list(tbl.get("commands"), "invalid route command")?;
            let callback_values =
                parse_string_list(tbl.get("callback_values"), "invalid callback_values")?;
            let callback_prefixes =
                parse_string_list(tbl.get("callback_prefixes"), "invalid callback_prefixes")?;
            let conversation_callbacks = parse_string_list(
                tbl.get("conversation_callbacks"),
                "invalid conversation_callbacks",
            )?;
            let raw_url_hosts = parse_string_list(tbl.get("url_hosts"), "invalid url_hosts")?;
            let mut url_hosts = Vec::with_capacity(raw_url_hosts.len());
            for h in raw_url_hosts {
                let lowered = h.to_lowercase();
                if !is_valid_url_host(&lowered) {
                    return Err("invalid url_hosts".to_string());
                }
                url_hosts.push(lowered);
            }

            if commands.iter().any(|c| !is_valid_command(c)) {
                return Err("invalid route command".to_string());
            }

            let topics = match tbl.get("topics") {
                Some(toml::Value::Array(arr)) => {
                    let mut list = Vec::with_capacity(arr.len());
                    for item in arr {
                        let t_tbl = item
                            .as_table()
                            .ok_or_else(|| "invalid topics".to_string())?;
                        let chat_id = t_tbl
                            .get("chat_id")
                            .ok_or_else(|| "invalid topics".to_string())
                            .and_then(toml_chat_id_to_string)?;
                        let thread_id = t_tbl
                            .get("thread_id")
                            .and_then(toml::Value::as_integer)
                            .ok_or_else(|| "invalid topics".to_string())?;
                        list.push(TopicRoute { chat_id, thread_id });
                    }
                    list
                }
                Some(_) => return Err("invalid topics".to_string()),
                None => Vec::new(),
            };

            let menu = match tbl.get("menu") {
                Some(toml::Value::Array(arr)) => {
                    let mut list = Vec::with_capacity(arr.len());
                    for item in arr {
                        let m_tbl = item
                            .as_table()
                            .ok_or_else(|| "invalid static command menu".to_string())?;
                        let cmd = m_tbl
                            .get("command")
                            .and_then(toml::Value::as_str)
                            .unwrap_or("");
                        let Some(desc) = m_tbl.get("description").and_then(toml::Value::as_str)
                        else {
                            return Err("invalid static command menu".to_string());
                        };
                        let desc_chars = desc.chars().count();
                        if !is_valid_command(cmd) || !(1..=256).contains(&desc_chars) {
                            return Err("invalid static command menu".to_string());
                        }
                        list.push(MenuCommand {
                            command: cmd.to_string(),
                            description: desc.to_string(),
                        });
                    }
                    list
                }
                Some(_) => return Err("invalid static command menu".to_string()),
                None => Vec::new(),
            };

            let default = parse_opt_bool(tbl.get("default"), false, "invalid default")?;
            let telegram_links =
                parse_opt_bool(tbl.get("telegram_links"), false, "invalid telegram_links")?;
            let date_ranges = parse_opt_bool(tbl.get("date_ranges"), false, "invalid date_ranges")?;
            let ack_on_delivery = parse_opt_bool(
                tbl.get("ack_on_delivery"),
                false,
                "invalid ack_on_delivery",
            )?;

            let command_prefix = match tbl.get("command_prefix") {
                Some(v) => v
                    .as_str()
                    .ok_or_else(|| "invalid command namespace".to_string())?
                    .to_string(),
                None => String::new(),
            };
            if !command_prefix.is_empty() && !is_valid_command_prefix(&command_prefix) {
                return Err("invalid command namespace".to_string());
            }

            for cmd in commands
                .iter()
                .map(String::as_str)
                .chain(menu.iter().map(|m| m.command.as_str()))
            {
                if !is_valid_command(&public_name(&command_prefix, cmd)) {
                    return Err("namespaced command exceeds Telegram limits".to_string());
                }
            }

            let raw_poll_limit = match tbl.get("poll_limit") {
                Some(v) => Some(
                    v.as_integer()
                        .ok_or_else(|| "invalid polling or reply context settings".to_string())?,
                ),
                None => None,
            };
            let poll_limit_i64 = raw_poll_limit.unwrap_or(100);
            let infer_thread = match tbl.get("infer_thread") {
                Some(v) => v
                    .as_str()
                    .ok_or_else(|| "invalid polling or reply context settings".to_string())?
                    .to_string(),
                None => String::new(),
            };
            if !(1..=100).contains(&poll_limit_i64)
                || !matches!(infer_thread.as_str(), "" | "serial" | "unique")
            {
                return Err("invalid polling or reply context settings".to_string());
            }
            if infer_thread == "serial" && raw_poll_limit != Some(1) {
                return Err("serial reply context requires poll_limit=1".to_string());
            }

            let capabilities_vec = match tbl.get("capabilities") {
                Some(_) => parse_string_list(tbl.get("capabilities"), "unknown binding capability")?,
                None => vec![
                    "send".to_string(),
                    "files".to_string(),
                    "commands".to_string(),
                ],
            };
            let mut capabilities = HashSet::with_capacity(capabilities_vec.len());
            for cap in capabilities_vec {
                if !matches!(cap.as_str(), "send" | "files" | "commands" | "topics") {
                    return Err("unknown binding capability".to_string());
                }
                capabilities.insert(cap);
            }

            if apps[app].mode == AppMode::Send
                && (!commands.is_empty()
                    || !callback_values.is_empty()
                    || !callback_prefixes.is_empty()
                    || !url_hosts.is_empty()
                    || !topics.is_empty()
                    || default
                    || telegram_links
                    || date_ranges)
            {
                return Err("send-only binding cannot receive updates".to_string());
            }

            bindings.insert(
                name.to_string(),
                BindingConfig {
                    name: name.to_string(),
                    bot: bot.to_string(),
                    app: app.to_string(),
                    credential,
                    credential_hash,
                    allowed_users,
                    allowed_chats,
                    commands,
                    callback_values,
                    callback_prefixes,
                    conversation_callbacks,
                    url_hosts,
                    topics,
                    menu,
                    default,
                    telegram_links,
                    date_ranges,
                    command_prefix,
                    capabilities,
                    poll_limit: poll_limit_i64 as usize,
                    infer_thread,
                    ack_on_delivery,
                },
            );
        }
    }

    for bot_name in bots.keys() {
        let selected: Vec<&BindingConfig> =
            bindings.values().filter(|b| &b.bot == bot_name).collect();
        let default_count = selected.iter().filter(|b| b.default).count();
        if selected.is_empty() || default_count > 1 {
            return Err("bot needs bindings and at most one default route".to_string());
        }
        let mut seen_commands = HashSet::new();
        let mut seen_topics = HashSet::new();
        let mut seen_prefixes = HashSet::new();
        let mut seen_hosts = HashSet::new();

        for b in selected {
            for cmd in &b.commands {
                let pub_cmd = public_name(&b.command_prefix, cmd);
                if !seen_commands.insert(pub_cmd) {
                    return Err("command route collision".to_string());
                }
            }
            for host in &b.url_hosts {
                if !seen_hosts.insert(host.clone()) {
                    return Err("url host route collision".to_string());
                }
            }
            if !b.command_prefix.is_empty() && !seen_prefixes.insert(b.command_prefix.clone()) {
                return Err("command namespace collision".to_string());
            }
            for topic in &b.topics {
                let identity = (topic.chat_id.clone(), topic.thread_id);
                if !seen_topics.insert(identity) {
                    return Err("topic route collision".to_string());
                }
            }
        }
    }

    Ok(Config {
        host,
        port,
        state_dir,
        upstream_base,
        proxy,
        max_request_bytes,
        admin_secret,
        bots,
        apps,
        bindings,
    })
}

fn toml_chat_id_to_string(val: &toml::Value) -> Result<String, String> {
    if let Some(i) = val.as_integer() {
        Ok(i.to_string())
    } else if let Some(s) = val.as_str() {
        Ok(s.to_string())
    } else {
        Err("invalid chat_id".to_string())
    }
}

fn parse_string_list(opt: Option<&toml::Value>, err_msg: &str) -> Result<Vec<String>, String> {
    let Some(val) = opt else {
        return Ok(Vec::new());
    };
    let arr = val.as_array().ok_or_else(|| err_msg.to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| err_msg.to_string())?;
        out.push(s.to_string());
    }
    Ok(out)
}

fn parse_opt_bool(opt: Option<&toml::Value>, default: bool, err_msg: &str) -> Result<bool, String> {
    match opt {
        Some(v) => v.as_bool().ok_or_else(|| err_msg.to_string()),
        None => Ok(default),
    }
}
