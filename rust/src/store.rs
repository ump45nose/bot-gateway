use std::collections::{HashMap, HashSet};
use std::fs::{self, DirBuilder};
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde_json::{Map, Value};

use crate::config::{BindingConfig, BotConfig};
use crate::router::{context as extract_context, RouteContext, RouterStore};

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS bots (
  name TEXT PRIMARY KEY,cursor INTEGER NOT NULL DEFAULT 0,active INTEGER NOT NULL DEFAULT 0,
  initialized INTEGER NOT NULL DEFAULT 0,identity TEXT,poll_at REAL NOT NULL DEFAULT 0,
  received_at REAL NOT NULL DEFAULT 0,error TEXT,pause_until REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS updates (
  bot TEXT NOT NULL,id INTEGER NOT NULL,body TEXT NOT NULL,received REAL NOT NULL,
  binding TEXT,reason TEXT,PRIMARY KEY(bot,id));
CREATE TABLE IF NOT EXISTS deliveries (
  binding TEXT NOT NULL,bot TEXT NOT NULL,update_id INTEGER NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,
  next_run REAL NOT NULL DEFAULT 0,error TEXT,confirmed REAL,
  PRIMARY KEY(binding,bot,update_id));
CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries(binding,status,next_run,update_id);
CREATE TABLE IF NOT EXISTS messages (
  bot TEXT NOT NULL,chat TEXT NOT NULL,id INTEGER NOT NULL,binding TEXT NOT NULL,
  thread INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(bot,chat,id));
CREATE TABLE IF NOT EXISTS callbacks (
  bot TEXT NOT NULL,id TEXT NOT NULL,binding TEXT NOT NULL,chat TEXT NOT NULL,
  thread INTEGER NOT NULL DEFAULT 0,acked INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(bot,id));
CREATE TABLE IF NOT EXISTS files (
  bot TEXT NOT NULL,binding TEXT NOT NULL,id TEXT NOT NULL,path TEXT,
  PRIMARY KEY(bot,binding,id));
CREATE TABLE IF NOT EXISTS conversations (
  bot TEXT NOT NULL,user INTEGER NOT NULL,chat TEXT NOT NULL,thread INTEGER NOT NULL,
  binding TEXT NOT NULL,expires REAL NOT NULL,PRIMARY KEY(bot,user,chat,thread));
CREATE TABLE IF NOT EXISTS contexts (
  binding TEXT NOT NULL,chat TEXT NOT NULL,id INTEGER NOT NULL,thread INTEGER NOT NULL,
  observed REAL NOT NULL,PRIMARY KEY(binding,chat,id));
CREATE TABLE IF NOT EXISTS consumers (
  binding TEXT PRIMARY KEY,poll_at REAL NOT NULL DEFAULT 0,offset INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS outbound (
  id TEXT PRIMARY KEY,binding TEXT NOT NULL,method TEXT NOT NULL,status TEXT NOT NULL,
  created REAL NOT NULL,finished REAL,error TEXT,chat TEXT,thread INTEGER,
  message_id INTEGER,fingerprint TEXT,response TEXT);
CREATE TABLE IF NOT EXISTS commands (
  binding TEXT NOT NULL,scope TEXT NOT NULL,language TEXT NOT NULL,
  body TEXT NOT NULL,PRIMARY KEY(binding,scope,language));
PRAGMA user_version=1;
";

pub fn now_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

pub fn ensure_state_dir(root: &Path) -> Result<(), String> {
    if !root.exists() {
        let mut builder = DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder
            .create(root)
            .map_err(|e| format!("failed to create state_dir: {e}"))?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct BotState {
    pub name: String,
    pub cursor: i64,
    pub active: bool,
    pub initialized: bool,
    pub identity: Option<String>,
    pub poll_at: f64,
    pub received_at: f64,
    pub error: Option<String>,
    pub pause_until: f64,
}

#[derive(Debug, Clone)]
pub struct DueDelivery {
    pub binding: String,
    pub bot: String,
    pub update_id: i64,
    pub attempts: i64,
    pub body: String,
}

#[derive(Debug, Clone)]
pub struct CommandRow {
    pub binding: String,
    pub scope: String,
    pub language: String,
    pub body: String,
}

#[derive(Debug)]
pub enum OutboundCheck {
    Proceed,
    Cached(u16, Value),
    Conflict(&'static str),
}

#[derive(Debug)]
pub enum ReplyThreadError {
    Required,
    InvalidParam,
}

#[derive(Debug, Serialize)]
pub struct AdminStatus {
    pub bots: Vec<BotStatusRow>,
    pub deliveries: Vec<BindingStatusCount>,
    pub ignored: Vec<IgnoredCount>,
    pub outbound: Vec<BindingStatusCount>,
    pub consumers: Vec<ConsumerRow>,
    pub recent_updates: Vec<RecentUpdateRow>,
    pub recent_deliveries: Vec<RecentDeliveryRow>,
    pub recent_outbound: Vec<RecentOutboundRow>,
}

#[derive(Debug, Serialize)]
pub struct BotStatusRow {
    pub name: String,
    pub active: i64,
    pub initialized: i64,
    pub poll_at: f64,
    pub received_at: f64,
    pub error: Option<String>,
    pub pause_until: f64,
}

#[derive(Debug, Serialize)]
pub struct BindingStatusCount {
    pub binding: String,
    pub status: String,
    pub count: i64,
}

#[derive(Debug, Serialize)]
pub struct IgnoredCount {
    pub reason: Option<String>,
    pub count: i64,
}

#[derive(Debug, Serialize)]
pub struct ConsumerRow {
    pub binding: String,
    pub poll_at: f64,
    pub offset: i64,
}

#[derive(Debug, Serialize)]
pub struct RecentUpdateRow {
    pub bot: String,
    pub id: i64,
    pub binding: Option<String>,
    pub reason: Option<String>,
    pub received: f64,
}

#[derive(Debug, Serialize)]
pub struct RecentDeliveryRow {
    pub binding: String,
    pub bot: String,
    pub update_id: i64,
    pub status: String,
    pub attempts: i64,
    pub error: Option<String>,
    pub confirmed: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct RecentOutboundRow {
    pub id: String,
    pub binding: String,
    pub method: String,
    pub status: String,
    pub created: f64,
    pub finished: Option<f64>,
    pub error: Option<String>,
    pub message_id: Option<i64>,
}

pub struct Store {
    pub root: PathBuf,
    pub path: PathBuf,
    conn: Mutex<Connection>,
}

impl Store {
    pub fn open(root: &Path) -> Result<Self, String> {
        ensure_state_dir(root)?;
        let path = root.join("gateway.sqlite3");
        let conn =
            Connection::open(&path).map_err(|e| format!("failed to open sqlite db: {e}"))?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=15000;
             PRAGMA cache_size=-128;
             PRAGMA temp_store=MEMORY;
             PRAGMA mmap_size=0;",
        )
        .map_err(|e| format!("failed to set sqlite pragmas: {e}"))?;
        conn.execute_batch(SCHEMA_SQL)
            .map_err(|e| format!("failed to initialize sqlite schema: {e}"))?;
        let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
        Ok(Self {
            root: root.to_path_buf(),
            path,
            conn: Mutex::new(conn),
        })
    }

    fn lock_conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn init_bots<'a, I>(&self, bots: I) -> Result<(), String>
    where
        I: IntoIterator<Item = &'a BotConfig>,
    {
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction()
            .map_err(|e| format!("sqlite tx error: {e}"))?;
        for bot in bots {
            tx.execute(
                "INSERT OR IGNORE INTO bots(name,active) VALUES(?1,?2)",
                params![bot.name, i64::from(bot.initially_active)],
            )
            .map_err(|e| format!("sqlite insert bot error: {e}"))?;
        }
        tx.commit().map_err(|e| format!("sqlite commit error: {e}"))
    }

    pub fn bot(&self, name: &str) -> Result<BotState, String> {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT name,cursor,active,initialized,identity,poll_at,received_at,error,pause_until FROM bots WHERE name=?1",
            params![name],
            |row| {
                Ok(BotState {
                    name: row.get(0)?,
                    cursor: row.get(1)?,
                    active: row.get::<_, i64>(2)? != 0,
                    initialized: row.get::<_, i64>(3)? != 0,
                    identity: row.get(4)?,
                    poll_at: row.get(5)?,
                    received_at: row.get(6)?,
                    error: row.get(7)?,
                    pause_until: row.get(8)?,
                })
            },
        )
        .map_err(|e| format!("sqlite bot query error: {e}"))
    }

    pub fn set_bot_identity(&self, name: &str, identity: &str) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET identity=?1 WHERE name=?2",
            params![identity, name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn set_bot_error(&self, name: &str, error: Option<&str>) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET error=?1 WHERE name=?2",
            params![error, name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn set_bot_poll_at(&self, name: &str, poll_at: f64) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET poll_at=?1 WHERE name=?2",
            params![poll_at, name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn set_bot_pause_until(&self, name: &str, pause_until: f64) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET pause_until=?1 WHERE name=?2",
            params![pause_until, name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn set_bot_initialized_cursor(&self, name: &str, cursor: i64) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET cursor=?1,initialized=1 WHERE name=?2",
            params![cursor, name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn set_bot_active(&self, name: &str, active: bool) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE bots SET active=?1,error=NULL WHERE name=?2",
            params![i64::from(active), name],
        )
        .map_err(|e| format!("sqlite update error: {e}"))?;
        Ok(())
    }

    pub fn ingest(
        &self,
        bot: &str,
        update: &Value,
        binding: Option<&str>,
        reason: &str,
        ctx: &RouteContext,
        lease_seconds: u64,
    ) -> Result<(), String> {
        let now = now_secs();
        let update_id = update
            .get("update_id")
            .and_then(Value::as_i64)
            .ok_or_else(|| "invalid_update".to_string())?;
        let body = serde_json::to_string(update).map_err(|e| e.to_string())?;

        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| format!("sqlite tx error: {e}"))?;

        let inserted = tx
            .execute(
                "INSERT OR IGNORE INTO updates VALUES(?1,?2,?3,?4,?5,?6)",
                params![bot, update_id, body, now, binding, reason],
            )
            .map_err(|e| format!("sqlite insert update error: {e}"))?;

        if inserted > 0 {
            if let Some(bname) = binding {
                tx.execute(
                    "INSERT INTO deliveries(binding,bot,update_id) VALUES(?1,?2,?3)",
                    params![bname, bot, update_id],
                )
                .map_err(|e| format!("sqlite insert delivery error: {e}"))?;

                if let (Some(cb_id), Some(chat)) = (&ctx.callback_id, &ctx.chat) {
                    tx.execute(
                        "INSERT OR IGNORE INTO callbacks(bot,id,binding,chat,thread) VALUES(?1,?2,?3,?4,?5)",
                        params![bot, cb_id, bname, chat, ctx.thread],
                    )
                    .map_err(|e| format!("sqlite insert callback error: {e}"))?;
                }

                Self::remember_files_tx(&tx, bot, bname, update)?;

                if lease_seconds > 0 {
                    if let (Some(user), Some(chat)) = (ctx.user, &ctx.chat) {
                        tx.execute(
                            "INSERT OR REPLACE INTO conversations VALUES(?1,?2,?3,?4,?5,?6)",
                            params![
                                bot,
                                user,
                                chat,
                                ctx.thread,
                                bname,
                                now + lease_seconds as f64
                            ],
                        )
                        .map_err(|e| format!("sqlite insert conversation error: {e}"))?;
                    }
                } else if reason == "conversation_route" {
                    if let (Some(user), Some(chat)) = (ctx.user, &ctx.chat) {
                        tx.execute(
                            "DELETE FROM conversations WHERE bot=?1 AND user=?2 AND chat=?3 AND thread=?4",
                            params![bot, user, chat, ctx.thread],
                        )
                        .map_err(|e| format!("sqlite delete conversation error: {e}"))?;
                    }
                }
            }
        }

        tx.execute(
            "UPDATE bots SET cursor=MAX(cursor,?1),received_at=?2,error=NULL WHERE name=?3",
            params![update_id + 1, now, bot],
        )
        .map_err(|e| format!("sqlite update bot cursor error: {e}"))?;

        tx.commit().map_err(|e| format!("sqlite commit error: {e}"))
    }

    pub fn poll(
        &self,
        binding: &str,
        offset: i64,
        limit: usize,
        ack_on_delivery: bool,
    ) -> Result<Vec<Value>, String> {
        let now = now_secs();
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| format!("sqlite tx error: {e}"))?;

        tx.execute(
            "INSERT OR REPLACE INTO consumers VALUES(?1,?2,?3)",
            params![binding, now, offset],
        )
        .map_err(|e| format!("sqlite consumer update error: {e}"))?;

        if offset > 0 {
            tx.execute(
                "UPDATE deliveries SET status='delivered',confirmed=?1 WHERE binding=?2 AND update_id<?3 AND status='pending'",
                params![now, binding, offset],
            )
            .map_err(|e| format!("sqlite ack error: {e}"))?;
        } else if offset < 0 {
            let neg_limit = -offset;
            let mut stmt = tx
                .prepare("SELECT update_id FROM deliveries WHERE binding=?1 AND status='pending' ORDER BY update_id DESC LIMIT ?2")
                .map_err(|e| e.to_string())?;
            let ids: Vec<i64> = stmt
                .query_map(params![binding, neg_limit], |r| r.get(0))
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            drop(stmt);
            if let Some(&min_id) = ids.iter().min() {
                tx.execute(
                    "UPDATE deliveries SET status='delivered',confirmed=?1 WHERE binding=?2 AND update_id<?3 AND status='pending'",
                    params![now, binding, min_id],
                )
                .map_err(|e| format!("sqlite negative offset ack error: {e}"))?;
            }
        }

        let mut stmt = tx
            .prepare(
                "SELECT u.body FROM deliveries d JOIN updates u ON u.bot=d.bot AND u.id=d.update_id
                 WHERE d.binding=?1 AND d.status='pending' ORDER BY d.update_id LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let raw_bodies: Vec<String> = stmt
            .query_map(params![binding, limit as i64], |r| r.get(0))
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        drop(stmt);

        let mut updates = Vec::with_capacity(raw_bodies.len());
        for body in raw_bodies {
            let val: Value = serde_json::from_str(&body).map_err(|e| e.to_string())?;
            updates.push(val);
        }

        if ack_on_delivery {
            for update in &updates {
                if let Some(uid) = update.get("update_id").and_then(Value::as_i64) {
                    tx.execute(
                        "UPDATE deliveries SET status='delivered',confirmed=?1 WHERE binding=?2 AND update_id=?3",
                        params![now, binding, uid],
                    )
                    .map_err(|e| e.to_string())?;
                }
            }
        }

        for update in &updates {
            let ctx = extract_context(update);
            if let (Some(mid), Some(chat)) = (ctx.message_id, ctx.chat) {
                tx.execute(
                    "INSERT OR REPLACE INTO contexts VALUES(?1,?2,?3,?4,?5)",
                    params![binding, chat, mid, ctx.thread, now],
                )
                .map_err(|e| e.to_string())?;
            }
        }

        tx.commit().map_err(|e| e.to_string())?;
        Ok(updates)
    }

    pub fn due(&self, binding: &str) -> Result<Option<DueDelivery>, String> {
        let now = now_secs();
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT d.binding,d.bot,d.update_id,d.attempts,u.body
             FROM deliveries d JOIN updates u ON u.bot=d.bot AND u.id=d.update_id
             WHERE d.binding=?1 AND d.status='pending' AND d.next_run<=?2
             ORDER BY d.update_id LIMIT 1",
            params![binding, now],
            |row| {
                Ok(DueDelivery {
                    binding: row.get(0)?,
                    bot: row.get(1)?,
                    update_id: row.get(2)?,
                    attempts: row.get(3)?,
                    body: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(|e| format!("sqlite due query error: {e}"))
    }

    pub fn delivery(
        &self,
        row: &DueDelivery,
        accepted: bool,
        error: Option<&str>,
        permanent: bool,
        delay_secs: u64,
    ) -> Result<(), String> {
        let now = now_secs();
        let status = if accepted {
            "delivered"
        } else if permanent {
            "failed"
        } else {
            "pending"
        };
        let confirmed = if accepted { Some(now) } else { None };
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE deliveries SET status=?1,attempts=attempts+1,error=?2,next_run=?3,confirmed=?4
             WHERE binding=?5 AND bot=?6 AND update_id=?7",
            params![
                status,
                error,
                now + delay_secs as f64,
                confirmed,
                row.binding,
                row.bot,
                row.update_id
            ],
        )
        .map_err(|e| format!("sqlite delivery update error: {e}"))?;
        Ok(())
    }

    pub fn remember(&self, bot: &str, binding: &str, result: &Value) -> Result<(), String> {
        let mut conn = self.lock_conn();
        let tx = conn.transaction().map_err(|e| e.to_string())?;
        Self::remember_files_tx(&tx, bot, binding, result)?;

        let items: Vec<&Value> = if let Some(arr) = result.as_array() {
            arr.iter().collect()
        } else {
            vec![result]
        };

        for msg in items {
            let Some(obj) = msg.as_object() else {
                continue;
            };
            let Some(chat_obj) = obj.get("chat").and_then(Value::as_object) else {
                continue;
            };
            let Some(chat_id) = chat_obj.get("id").and_then(|v| {
                v.as_i64()
                    .map(|i| i.to_string())
                    .or_else(|| v.as_str().map(str::to_string))
            }) else {
                continue;
            };
            let Some(mid) = obj.get("message_id").and_then(Value::as_i64) else {
                continue;
            };
            if mid != 0 {
                let thread = obj
                    .get("message_thread_id")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                tx.execute(
                    "INSERT OR REPLACE INTO messages VALUES(?1,?2,?3,?4,?5)",
                    params![bot, chat_id, mid, binding, thread],
                )
                .map_err(|e| e.to_string())?;
            }
        }
        tx.commit().map_err(|e| e.to_string())
    }

    fn remember_files_tx(
        conn: &Connection,
        bot: &str,
        binding: &str,
        value: &Value,
    ) -> Result<(), String> {
        match value {
            Value::Object(map) => {
                if let Some(fid) = map.get("file_id").and_then(Value::as_str) {
                    conn.execute(
                        "INSERT OR IGNORE INTO files(bot,binding,id) VALUES(?1,?2,?3)",
                        params![bot, binding, fid],
                    )
                    .map_err(|e| e.to_string())?;
                }
                for child in map.values() {
                    Self::remember_files_tx(conn, bot, binding, child)?;
                }
            }
            Value::Array(arr) => {
                for child in arr {
                    Self::remember_files_tx(conn, bot, binding, child)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn set_file_path(
        &self,
        bot: &str,
        binding: &str,
        file_id: &str,
        file_path: &str,
    ) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE files SET path=?1 WHERE bot=?2 AND binding=?3 AND id=?4",
            params![file_path, bot, binding, file_id],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn file_allowed_by_id(&self, binding: &BindingConfig, file_id: Option<&str>) -> bool {
        let Some(fid) = file_id else {
            return false;
        };
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT 1 FROM files WHERE bot=?1 AND binding=?2 AND id=?3",
            params![binding.bot, binding.name, fid],
            |_| Ok(()),
        )
        .optional()
        .ok()
        .flatten()
        .is_some()
    }

    pub fn file_allowed_by_path(&self, binding: &BindingConfig, path: &str) -> bool {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT 1 FROM files WHERE bot=?1 AND binding=?2 AND path=?3",
            params![binding.bot, binding.name, path],
            |_| Ok(()),
        )
        .optional()
        .ok()
        .flatten()
        .is_some()
    }

    pub fn callback_binding(&self, bot: &str, callback_id: &str) -> Option<String> {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT binding FROM callbacks WHERE bot=?1 AND id=?2",
            params![bot, callback_id],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    pub fn callback_acked(&self, bot: &str, callback_id: &str) -> bool {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT acked FROM callbacks WHERE bot=?1 AND id=?2",
            params![bot, callback_id],
            |r| r.get::<_, i64>(0),
        )
        .optional()
        .ok()
        .flatten()
        .unwrap_or(0)
            != 0
    }

    pub fn mark_callback_acked(&self, bot: &str, callback_id: &str) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE callbacks SET acked=1 WHERE bot=?1 AND id=?2",
            params![bot, callback_id],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn reply_thread(
        &self,
        binding: &BindingConfig,
        params_map: &Map<String, Value>,
    ) -> Result<Option<i64>, ReplyThreadError> {
        let Some(chat_val) = params_map.get("chat_id") else {
            return Ok(None);
        };
        let chat_str = match chat_val {
            Value::Null => return Ok(None),
            Value::String(s) if s.is_empty() => return Ok(None),
            Value::Number(n) if n.as_i64() == Some(0) => return Ok(None),
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            _ => return Err(ReplyThreadError::InvalidParam),
        };

        let reply_from_params = match params_map.get("reply_parameters") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(Value::String(s)) => {
                let parsed: Value =
                    serde_json::from_str(s).map_err(|_| ReplyThreadError::Required)?;
                let obj = parsed.as_object().ok_or(ReplyThreadError::InvalidParam)?;
                obj.get("message_id")
                    .map(parse_json_i64)
                    .transpose()
                    .map_err(|_| ReplyThreadError::Required)?
            }
            Some(Value::Object(obj)) => obj
                .get("message_id")
                .map(parse_json_i64)
                .transpose()
                .map_err(|_| ReplyThreadError::Required)?,
            Some(_) => return Err(ReplyThreadError::InvalidParam),
        };

        let direct_reply = match params_map.get("reply_to_message_id") {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) if s.is_empty() => None,
            Some(v) => Some(parse_json_i64(v).map_err(|_| ReplyThreadError::Required)?),
        };

        let reply_id = direct_reply.filter(|&id| id != 0).or(reply_from_params.filter(|&id| id != 0));
        let conn = self.lock_conn();

        if let Some(rid) = reply_id {
            if let Some(thread) = conn
                .query_row(
                    "SELECT thread FROM contexts WHERE binding=?1 AND chat=?2 AND id=?3",
                    params![binding.name, chat_str, rid],
                    |r| r.get::<_, i64>(0),
                )
                .optional()
                .map_err(|_| ReplyThreadError::InvalidParam)?
            {
                return Ok(Some(thread));
            }
        }

        if !binding.infer_thread.is_empty() {
            let cutoff = now_secs() - 600.0;
            let mut stmt = conn
                .prepare("SELECT thread FROM contexts WHERE binding=?1 AND chat=?2 AND observed>?3 ORDER BY observed DESC")
                .map_err(|_| ReplyThreadError::InvalidParam)?;
            let threads: Vec<i64> = stmt
                .query_map(params![binding.name, chat_str, cutoff], |r| r.get(0))
                .map_err(|_| ReplyThreadError::InvalidParam)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| ReplyThreadError::InvalidParam)?;
            if !threads.is_empty() {
                let unique: HashSet<i64> = threads.iter().copied().collect();
                if binding.infer_thread == "serial" || unique.len() == 1 {
                    return Ok(Some(threads[0]));
                }
                return Err(ReplyThreadError::Required);
            }
        }

        Ok(None)
    }

    pub fn outbound_begin(
        &self,
        receipt: &str,
        binding: &str,
        method: &str,
        chat: &str,
        thread: i64,
        fingerprint: &str,
    ) -> Result<OutboundCheck, String> {
        let now = now_secs();
        let mut conn = self.lock_conn();
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|e| e.to_string())?;

        let existing: Option<(Option<String>, Option<String>)> = tx
            .query_row(
                "SELECT fingerprint,response FROM outbound WHERE id=?1",
                params![receipt],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;

        let outcome = if let Some((old_fp, old_resp)) = existing {
            if old_fp.as_deref() != Some(fingerprint) {
                OutboundCheck::Conflict("request_id_conflict")
            } else if let Some(resp_raw) = old_resp {
                let cached: Value = serde_json::from_str(&resp_raw).map_err(|e| e.to_string())?;
                let ok = cached.get("ok").and_then(Value::as_bool).unwrap_or(false);
                let code = cached
                    .get("error_code")
                    .and_then(Value::as_i64)
                    .unwrap_or(200) as u16;
                if ok || !matches!(code, 429 | 500 | 502 | 503 | 504) {
                    OutboundCheck::Cached(if ok { 200 } else { code }, cached)
                } else {
                    tx.execute(
                        "UPDATE outbound SET status='sending',finished=NULL,error=NULL,response=NULL WHERE id=?1",
                        params![receipt],
                    )
                    .map_err(|e| e.to_string())?;
                    OutboundCheck::Proceed
                }
            } else {
                OutboundCheck::Conflict("outbound_outcome_unknown")
            }
        } else {
            tx.execute(
                "INSERT INTO outbound(id,binding,method,status,created,chat,thread,fingerprint) VALUES(?1,?2,?3,'sending',?4,?5,?6,?7)",
                params![receipt, binding, method, now, chat, thread, fingerprint],
            )
            .map_err(|e| e.to_string())?;
            OutboundCheck::Proceed
        };

        tx.commit().map_err(|e| e.to_string())?;
        Ok(outcome)
    }

    pub fn outbound_finish(&self, receipt: &str, result: &Value) -> Result<(), String> {
        let now = now_secs();
        let ok = result.get("ok").and_then(Value::as_bool).unwrap_or(false);
        let uncertain = result
            .get("gateway_uncertain")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let status = if ok {
            "sent"
        } else if uncertain {
            "unknown"
        } else {
            "failed"
        };
        let error = if ok {
            None
        } else {
            let desc = result
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or("api_error");
            Some(desc.chars().take(300).collect::<String>())
        };
        let response = if !uncertain {
            Some(serde_json::to_string(result).map_err(|e| e.to_string())?)
        } else {
            None
        };
        let message_val = match result.get("result") {
            Some(Value::Array(arr)) => arr.first(),
            other => other,
        };
        let message_id = message_val
            .and_then(Value::as_object)
            .and_then(|m| m.get("message_id"))
            .and_then(Value::as_i64);

        let conn = self.lock_conn();
        conn.execute(
            "UPDATE outbound SET status=?1,finished=?2,error=?3,response=?4,message_id=?5 WHERE id=?6",
            params![status, now, error, response, message_id, receipt],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn get_commands(
        &self,
        binding: &str,
        scope_key: &str,
        language: &str,
    ) -> Result<Option<String>, String> {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT body FROM commands WHERE binding=?1 AND scope=?2 AND language=?3",
            params![binding, scope_key, language],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())
    }

    pub fn set_commands(
        &self,
        binding: &str,
        scope_key: &str,
        language: &str,
        body: &str,
    ) -> Result<(), String> {
        let conn = self.lock_conn();
        conn.execute(
            "INSERT OR REPLACE INTO commands VALUES(?1,?2,?3,?4)",
            params![binding, scope_key, language, body],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn all_commands_for_bindings(
        &self,
        binding_names: &[&str],
    ) -> Result<HashMap<String, Vec<CommandRow>>, String> {
        let conn = self.lock_conn();
        let mut out = HashMap::with_capacity(binding_names.len());
        let mut stmt = conn
            .prepare("SELECT binding,scope,language,body FROM commands WHERE binding=?1")
            .map_err(|e| e.to_string())?;
        for &bname in binding_names {
            let rows = stmt
                .query_map(params![bname], |r| {
                    Ok(CommandRow {
                        binding: r.get(0)?,
                        scope: r.get(1)?,
                        language: r.get(2)?,
                        body: r.get(3)?,
                    })
                })
                .map_err(|e| e.to_string())?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?;
            out.insert(bname.to_string(), rows);
        }
        Ok(out)
    }

    pub fn status(&self) -> Result<AdminStatus, String> {
        let conn = self.lock_conn();
        let bots = collect_rows(
            &conn,
            "SELECT name,active,initialized,poll_at,received_at,error,pause_until FROM bots ORDER BY name",
            |r| {
                Ok(BotStatusRow {
                    name: r.get(0)?,
                    active: r.get(1)?,
                    initialized: r.get(2)?,
                    poll_at: r.get(3)?,
                    received_at: r.get(4)?,
                    error: r.get(5)?,
                    pause_until: r.get(6)?,
                })
            },
        )?;

        let deliveries = collect_rows(
            &conn,
            "SELECT binding,status,COUNT(*) count FROM deliveries GROUP BY binding,status",
            |r| {
                Ok(BindingStatusCount {
                    binding: r.get(0)?,
                    status: r.get(1)?,
                    count: r.get(2)?,
                })
            },
        )?;

        let ignored = collect_rows(
            &conn,
            "SELECT reason,COUNT(*) count FROM updates WHERE binding IS NULL GROUP BY reason",
            |r| {
                Ok(IgnoredCount {
                    reason: r.get(0)?,
                    count: r.get(1)?,
                })
            },
        )?;

        let outbound = collect_rows(
            &conn,
            "SELECT binding,status,COUNT(*) count FROM outbound GROUP BY binding,status",
            |r| {
                Ok(BindingStatusCount {
                    binding: r.get(0)?,
                    status: r.get(1)?,
                    count: r.get(2)?,
                })
            },
        )?;

        let consumers = collect_rows(
            &conn,
            "SELECT binding,poll_at,offset FROM consumers ORDER BY binding",
            |r| {
                Ok(ConsumerRow {
                    binding: r.get(0)?,
                    poll_at: r.get(1)?,
                    offset: r.get(2)?,
                })
            },
        )?;

        let recent_updates = collect_rows(
            &conn,
            "SELECT bot,id,binding,reason,received FROM updates ORDER BY received DESC LIMIT 20",
            |r| {
                Ok(RecentUpdateRow {
                    bot: r.get(0)?,
                    id: r.get(1)?,
                    binding: r.get(2)?,
                    reason: r.get(3)?,
                    received: r.get(4)?,
                })
            },
        )?;

        let recent_deliveries = collect_rows(
            &conn,
            "SELECT binding,bot,update_id,status,attempts,error,confirmed FROM deliveries ORDER BY rowid DESC LIMIT 20",
            |r| {
                Ok(RecentDeliveryRow {
                    binding: r.get(0)?,
                    bot: r.get(1)?,
                    update_id: r.get(2)?,
                    status: r.get(3)?,
                    attempts: r.get(4)?,
                    error: r.get(5)?,
                    confirmed: r.get(6)?,
                })
            },
        )?;

        let recent_outbound = collect_rows(
            &conn,
            "SELECT id,binding,method,status,created,finished,error,message_id FROM outbound ORDER BY created DESC LIMIT 20",
            |r| {
                Ok(RecentOutboundRow {
                    id: r.get(0)?,
                    binding: r.get(1)?,
                    method: r.get(2)?,
                    status: r.get(3)?,
                    created: r.get(4)?,
                    finished: r.get(5)?,
                    error: r.get(6)?,
                    message_id: r.get(7)?,
                })
            },
        )?;

        Ok(AdminStatus {
            bots,
            deliveries,
            ignored,
            outbound,
            consumers,
            recent_updates,
            recent_deliveries,
            recent_outbound,
        })
    }
}

fn collect_rows<T, F>(conn: &Connection, sql: &str, f: F) -> Result<Vec<T>, String>
where
    F: FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
{
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let mapped = stmt.query_map([], f).map_err(|e| e.to_string())?;
    let rows: Vec<T> = mapped
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?;
    Ok(rows)
}

impl RouterStore for Store {
    fn bot_identity(&self, bot: &str) -> Option<String> {
        self.bot(bot).ok().and_then(|b| b.identity)
    }

    fn owner(&self, bot: &str, chat: &str, message_id: i64) -> Option<String> {
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT binding FROM messages WHERE bot=?1 AND chat=?2 AND id=?3",
            params![bot, chat, message_id],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
    }

    fn conversation(&self, bot: &str, ctx: &RouteContext) -> Option<String> {
        let (Some(user), Some(chat)) = (ctx.user, ctx.chat.as_deref()) else {
            return None;
        };
        let conn = self.lock_conn();
        conn.query_row(
            "SELECT binding FROM conversations WHERE bot=?1 AND user=?2 AND chat=?3 AND thread=?4 AND expires>?5",
            params![bot, user, chat, ctx.thread, now_secs()],
            |r| r.get(0),
        )
        .optional()
        .ok()
        .flatten()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct InvalidInput;

pub fn parse_json_i64(val: &Value) -> Result<i64, InvalidInput> {
    if let Some(i) = val.as_i64() {
        Ok(i)
    } else if let Some(s) = val.as_str() {
        s.trim().parse::<i64>().map_err(|_| InvalidInput)
    } else {
        Err(InvalidInput)
    }
}

/// Deterministic sorted-key JSON matching Python `json.dumps(..., sort_keys=True, ensure_ascii=False)`.
pub fn python_sorted_json(value: &Value, compact: bool) -> String {
    let mut out = String::new();
    write_sorted_json(value, &mut out, compact);
    out
}

fn write_sorted_json(value: &Value, out: &mut String, compact: bool) {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
            if let Ok(s) = serde_json::to_string(value) {
                out.push_str(&s);
            }
        }
        Value::Array(arr) => {
            out.push('[');
            for (idx, item) in arr.iter().enumerate() {
                if idx > 0 {
                    out.push_str(if compact { "," } else { ", " });
                }
                write_sorted_json(item, out, compact);
            }
            out.push(']');
        }
        Value::Object(map) => {
            out.push('{');
            // serde_json::Map without `preserve_order` is already backed by BTreeMap (sorted keys).
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            for (idx, k) in keys.iter().enumerate() {
                if idx > 0 {
                    out.push_str(if compact { "," } else { ", " });
                }
                if let Ok(ks) = serde_json::to_string(k) {
                    out.push_str(&ks);
                }
                out.push_str(if compact { ":" } else { ": " });
                write_sorted_json(&map[*k], out, compact);
            }
            out.push('}');
        }
    }
}
