//! Relay antara server (HP) dan agent di laptop.
//!
//! Agent menyambung KE server lewat WebSocket (koneksi keluar dari laptop), jadi laptop
//! tidak perlu membuka port apa pun. Server mengirim permintaan `{id, op, args}`; agent
//! membalas `{id, ok, result|error}`. Untuk file, agent mengirim JSON `binary: true`
//! lalu langsung satu frame Binary berisi isi file.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Mutex, MutexGuard,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

pub const MAX_FILE_BYTES: usize = 15 * 1024 * 1024;
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;
const MAX_ACTIVITY: usize = 50;
const KEEPALIVE: Duration = Duration::from_secs(25);

/// Kunci mutex; mutex yang "poisoned" tetap dipakai supaya server tidak mati.
pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Clone, Serialize, Default)]
pub struct AgentInfo {
    pub hostname: String,
    pub os: String,
    pub roots: Vec<String>,
    pub allow_write: bool,
    pub allow_shell: bool,
    pub allow_screen: bool,
    pub version: String,
    pub connected_at: u64,
}

pub enum AgentReply {
    Ok(Value),
    File(Value, Vec<u8>),
    Err(String),
}

struct AgentConn {
    tx: mpsc::Sender<Message>,
    info: AgentInfo,
    session: u64,
}

#[derive(Clone, Serialize)]
pub struct Activity {
    pub t: u64,
    pub op: String,
    pub summary: String,
    pub ok: bool,
}

pub struct RemoteHub {
    conn: Mutex<Option<AgentConn>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<AgentReply>>>,
    next_id: AtomicU64,
    next_session: AtomicU64,
    activity: Mutex<VecDeque<Activity>>,
    enabled: AtomicBool,
    frame: Mutex<Option<(u64, Vec<u8>)>>,
    frame_seq: AtomicU64,
    streaming: AtomicBool,
    last_view: AtomicU64,
}

impl RemoteHub {
    pub fn new(enabled: bool) -> Self {
        Self {
            conn: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            next_session: AtomicU64::new(0),
            activity: Mutex::new(VecDeque::new()),
            enabled: AtomicBool::new(enabled),
            frame: Mutex::new(None),
            frame_seq: AtomicU64::new(0),
            streaming: AtomicBool::new(false),
            last_view: AtomicU64::new(0),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn set_enabled(&self, value: bool) {
        self.enabled.store(value, Ordering::Relaxed);
    }

    pub fn is_streaming(&self) -> bool {
        self.streaming.load(Ordering::Relaxed)
    }

    pub fn set_streaming(&self, value: bool) {
        self.streaming.store(value, Ordering::Relaxed);
        if !value {
            *lock(&self.frame) = None;
        }
    }

    /// Penonton masih aktif (dipanggil tiap kali app meminta frame).
    pub fn touch_view(&self) {
        self.last_view.store(now_secs(), Ordering::Relaxed);
    }

    pub fn view_idle_secs(&self) -> u64 {
        now_secs().saturating_sub(self.last_view.load(Ordering::Relaxed))
    }

    fn store_frame(&self, bytes: Vec<u8>) {
        if !self.is_streaming() || bytes.is_empty() || bytes.len() > MAX_FRAME_BYTES {
            return;
        }
        let seq = self.frame_seq.fetch_add(1, Ordering::Relaxed) + 1;
        *lock(&self.frame) = Some((seq, bytes));
    }

    /// Frame terbaru kalau lebih baru dari `since`.
    pub fn latest_frame(&self, since: u64) -> Option<(u64, Vec<u8>)> {
        lock(&self.frame).as_ref().filter(|(seq, _)| *seq > since).cloned()
    }

    pub fn info(&self) -> Option<AgentInfo> {
        lock(&self.conn).as_ref().map(|c| c.info.clone())
    }

    pub fn record(&self, op: &str, summary: String, ok: bool) {
        let mut log = lock(&self.activity);
        log.push_front(Activity {
            t: now_secs(),
            op: op.to_string(),
            summary,
            ok,
        });
        log.truncate(MAX_ACTIVITY);
    }

    /// Aktivitas terbaru lebih dulu.
    pub fn activity(&self) -> Vec<Activity> {
        lock(&self.activity).iter().cloned().collect()
    }

    pub async fn call(&self, op: &str, args: Value, timeout: Duration) -> Result<AgentReply, String> {
        let tx = lock(&self.conn)
            .as_ref()
            .map(|c| c.tx.clone())
            .ok_or_else(|| "Laptop tidak terhubung".to_string())?;

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (otx, orx) = oneshot::channel();
        lock(&self.pending).insert(id, otx);

        let text = json!({ "id": id, "op": op, "args": args }).to_string();
        if tx.send(Message::Text(text)).await.is_err() {
            lock(&self.pending).remove(&id);
            return Err("Koneksi laptop terputus".to_string());
        }

        match tokio::time::timeout(timeout, orx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err("Koneksi laptop terputus".to_string()),
            Err(_) => {
                lock(&self.pending).remove(&id);
                Err("Laptop tidak merespons (timeout)".to_string())
            }
        }
    }

    fn complete(&self, id: u64, reply: AgentReply) {
        let sender = lock(&self.pending).remove(&id);
        if let Some(tx) = sender {
            let _ = tx.send(reply);
        }
    }

    fn drop_conn(&self, session: u64) {
        let removed = {
            let mut guard = lock(&self.conn);
            if guard.as_ref().is_some_and(|c| c.session == session) {
                *guard = None;
                true
            } else {
                false
            }
        };
        if removed {
            let drained: Vec<_> = lock(&self.pending).drain().collect();
            for (_, tx) in drained {
                let _ = tx.send(AgentReply::Err("Laptop terputus".to_string()));
            }
            self.set_streaming(false);
        }
    }
}

fn parse_info(hello: &Value) -> AgentInfo {
    let text = |key: &str, default: &str| -> String {
        hello[key]
            .as_str()
            .unwrap_or(default)
            .chars()
            .take(80)
            .collect()
    };
    AgentInfo {
        hostname: text("hostname", "laptop"),
        os: text("os", "unknown"),
        roots: hello["roots"]
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(|v| v.as_str().map(|s| s.chars().take(260).collect()))
                    .take(20)
                    .collect()
            })
            .unwrap_or_default(),
        allow_write: hello["allow_write"].as_bool().unwrap_or(false),
        allow_shell: hello["allow_shell"].as_bool().unwrap_or(false),
        allow_screen: hello["allow_screen"].as_bool().unwrap_or(false),
        version: text("version", ""),
        connected_at: now_secs(),
    }
}

/// Satu sesi WebSocket agent. Berjalan sampai agent putus.
pub async fn run_agent_socket(hub: std::sync::Arc<RemoteHub>, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let (tx, mut rx) = mpsc::channel::<Message>(32);
    let session = hub.next_session.fetch_add(1, Ordering::Relaxed) + 1;

    let writer = tokio::spawn(async move {
        let mut tick = tokio::time::interval(KEEPALIVE);
        loop {
            tokio::select! {
                outgoing = rx.recv() => match outgoing {
                    Some(msg) => {
                        if sink.send(msg).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                },
                _ = tick.tick() => {
                    if sink.send(Message::Ping(Vec::new())).await.is_err() {
                        break;
                    }
                }
            }
        }
        let _ = sink.close().await;
    });

    let mut said_hello = false;
    let mut awaiting_binary: Option<(u64, Value)> = None;
    let mut awaiting_frame = false;

    while let Some(item) = stream.next().await {
        let Ok(msg) = item else { break };
        match msg {
            Message::Text(text) => {
                let Ok(value) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                if let Some(hello) = value.get("hello") {
                    let info = parse_info(hello);
                    println!("[agent] terhubung: {} ({})", info.hostname, info.os);
                    let old = lock(&hub.conn).replace(AgentConn {
                        tx: tx.clone(),
                        info,
                        session,
                    });
                    if let Some(old) = old {
                        let _ = old.tx.try_send(Message::Close(None));
                    }
                    said_hello = true;
                    continue;
                }
                if !said_hello {
                    continue;
                }
                if value.get("frame").is_some() {
                    awaiting_frame = true;
                    continue;
                }
                let Some(id) = value["id"].as_u64() else {
                    continue;
                };
                if value["ok"].as_bool() == Some(true) {
                    if value["binary"].as_bool() == Some(true) {
                        awaiting_binary = Some((id, value["result"].clone()));
                    } else {
                        hub.complete(id, AgentReply::Ok(value["result"].clone()));
                    }
                } else {
                    let error = value["error"].as_str().unwrap_or("error tidak diketahui");
                    hub.complete(id, AgentReply::Err(error.chars().take(500).collect()));
                }
            }
            Message::Binary(bytes) => {
                if awaiting_frame {
                    awaiting_frame = false;
                    hub.store_frame(bytes);
                } else if let Some((id, meta)) = awaiting_binary.take() {
                    hub.complete(id, AgentReply::File(meta, bytes));
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    println!("[agent] terputus");
    hub.drop_conn(session);
    writer.abort();
}

fn func(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": required,
            }
        }
    })
}

/// Definisi tool (format OpenAI). Tool tulis/perintah hanya muncul kalau agent mengizinkan.
pub fn tool_definitions(info: &AgentInfo) -> Vec<Value> {
    let mut tools = vec![
        func(
            "list_dir",
            "List files and folders in a directory on the user's laptop.",
            json!({ "path": { "type": "string", "description": "Absolute directory path" } }),
            &["path"],
        ),
        func(
            "search_files",
            "Search file and folder names under a directory (substring, or wildcard like *.pdf).",
            json!({
                "query": { "type": "string" },
                "path": { "type": "string", "description": "Directory to search in (default: first allowed folder)" },
                "max_results": { "type": "integer" }
            }),
            &["query"],
        ),
        func(
            "read_text_file",
            "Read a text file (truncated). Not for binary files.",
            json!({
                "path": { "type": "string" },
                "max_chars": { "type": "integer", "description": "Default 8000, max 20000" }
            }),
            &["path"],
        ),
        func(
            "send_file",
            "Send a file from the laptop to the user's chat as a downloadable attachment (max 15 MB).",
            json!({ "path": { "type": "string" } }),
            &["path"],
        ),
    ];
    if info.allow_write {
        tools.push(func(
            "write_text_file",
            "Create a text file on the laptop. Fails if it exists unless overwrite is true.",
            json!({
                "path": { "type": "string" },
                "content": { "type": "string" },
                "overwrite": { "type": "boolean" }
            }),
            &["path", "content"],
        ));
    }
    if info.allow_shell {
        tools.push(func(
            "run_command",
            "Run a shell command on the laptop (PowerShell on Windows). Returns exit code, stdout, stderr.",
            json!({
                "command": { "type": "string" },
                "cwd": { "type": "string", "description": "Working directory inside an allowed folder" },
                "timeout_seconds": { "type": "integer", "description": "Default 30, max 60" }
            }),
            &["command"],
        ));
    }
    tools
}

/// Ringkasan singkat satu pemanggilan tool untuk log aktivitas.
pub fn summarize(op: &str, args: &Value) -> String {
    let field = |key: &str| args[key].as_str().unwrap_or("").to_string();
    let text = match op {
        "list_dir" | "read_text_file" | "send_file" | "write_text_file" => field("path"),
        "search_files" => format!("{} di {}", field("query"), field("path")),
        "run_command" => field("command"),
        _ => String::new(),
    };
    text.chars().take(160).collect()
}
