//! Agent laptop: menyambung ke server asisten lewat WebSocket dan menjalankan
//! operasi file/perintah yang diminta, dibatasi oleh agent.toml.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use base64::Engine;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    sync::mpsc,
    task::JoinHandle,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const MAX_LIST: usize = 300;
const MAX_SEARCH_VISIT: usize = 50_000;
const MAX_SEARCH_DEPTH: usize = 8;
const MAX_READ_BYTES: u64 = 100_000;
const MAX_WRITE_BYTES: usize = 200_000;
const MAX_OUTPUT_CHARS: usize = 8000;
const LOG_FILE: &str = "agent.log";

#[derive(Deserialize)]
struct FileConfig {
    server: String,
    token: String,
    roots: Vec<String>,
    #[serde(default)]
    allow_write: bool,
    #[serde(default)]
    allow_shell: bool,
    #[serde(default)]
    allow_risky_commands: bool,
    /// Izinkan server menampilkan layar laptop (hanya lihat, tanpa kontrol).
    #[serde(default)]
    allow_screen: bool,
    /// Khusus uji coba di non-Windows: perintah shell yang mencetak satu frame JPEG base64 per baris.
    #[serde(default)]
    screen_command: Option<String>,
    #[serde(default = "default_max_mb")]
    max_file_mb: u64,
}

fn default_max_mb() -> u64 {
    15
}

struct Config {
    file: FileConfig,
    roots: Vec<PathBuf>,
}

fn log(message: &str) {
    use std::io::Write;
    let line = format!("{message}\n");
    print!("{line}");
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(LOG_FILE) {
        let _ = f.write_all(line.as_bytes());
    }
}

/// Hilangkan awalan \\?\ milik Windows supaya path mudah dibaca.
fn display(path: &Path) -> String {
    let text = path.to_string_lossy().to_string();
    text.strip_prefix(r"\\?\").unwrap_or(&text).to_string()
}

fn truncate(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_string();
    }
    let mut out: String = text.chars().take(max).collect();
    out.push_str("\n...[dipotong]");
    out
}

// ---------------------------------------------------------------------------
// Path
// ---------------------------------------------------------------------------

fn within_roots(cfg: &Config, path: &Path) -> bool {
    cfg.roots.iter().any(|root| path.starts_with(root))
}

fn absolute(cfg: &Config, raw: &str) -> PathBuf {
    let cleaned = raw.trim().trim_matches('"');
    let path = PathBuf::from(cleaned);
    if path.is_absolute() {
        path
    } else {
        cfg.roots[0].join(path)
    }
}

/// Path yang sudah ada, harus berada di dalam roots setelah symlink/".." diselesaikan.
fn resolve_existing(cfg: &Config, raw: &str) -> Result<PathBuf, String> {
    if raw.trim().is_empty() {
        return Err("path kosong".to_string());
    }
    let canon = absolute(cfg, raw)
        .canonicalize()
        .map_err(|e| format!("path tidak ditemukan: {e}"))?;
    if within_roots(cfg, &canon) {
        Ok(canon)
    } else {
        Err("path di luar folder yang diizinkan".to_string())
    }
}

// ---------------------------------------------------------------------------
// Operasi
// ---------------------------------------------------------------------------

enum Outcome {
    Text(String),
    File { name: String, bytes: Vec<u8> },
}

fn arg_str<'a>(args: &'a Value, key: &str) -> &'a str {
    args[key].as_str().unwrap_or("")
}

async fn op_list_dir(cfg: &Config, args: &Value) -> Result<Outcome, String> {
    let dir = resolve_existing(cfg, arg_str(args, "path"))?;
    let mut reader = tokio::fs::read_dir(&dir).await.map_err(|e| format!("gagal membuka folder: {e}"))?;
    let mut entries: Vec<(bool, String, u64)> = Vec::new();
    let mut total = 0usize;
    while let Ok(Some(entry)) = reader.next_entry().await {
        total += 1;
        if entries.len() >= MAX_LIST {
            continue;
        }
        let meta = entry.metadata().await.ok();
        let is_dir = meta.as_ref().is_some_and(|m| m.is_dir());
        let size = meta.map(|m| m.len()).unwrap_or(0);
        entries.push((is_dir, entry.file_name().to_string_lossy().to_string(), size));
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.to_lowercase().cmp(&b.1.to_lowercase())));
    let mut out = format!("Isi {} ({total} item):\n", display(&dir));
    for (is_dir, name, size) in &entries {
        if *is_dir {
            out.push_str(&format!("[folder] {name}\n"));
        } else {
            out.push_str(&format!("{name}  ({} KB)\n", size.div_ceil(1024)));
        }
    }
    if total > entries.len() {
        out.push_str(&format!("...dan {} item lagi\n", total - entries.len()));
    }
    Ok(Outcome::Text(out))
}

fn glob_match(pattern: &[char], text: &[char]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star, mut mark) = (None::<usize>, 0usize);
    while t < text.len() {
        if p < pattern.len() && (pattern[p] == '?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == '*' {
            star = Some(p);
            mark = t;
            p += 1;
        } else if let Some(s) = star {
            p = s + 1;
            mark += 1;
            t = mark;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

fn name_matches(query: &str, name: &str) -> bool {
    let name = name.to_lowercase();
    if query.contains('*') || query.contains('?') {
        let q: Vec<char> = query.chars().collect();
        let n: Vec<char> = name.chars().collect();
        glob_match(&q, &n)
    } else {
        name.contains(query)
    }
}

async fn op_search(cfg: &Arc<Config>, args: &Value) -> Result<Outcome, String> {
    let query = arg_str(args, "query").trim().to_lowercase();
    if query.is_empty() {
        return Err("query kosong".to_string());
    }
    let start = match arg_str(args, "path") {
        "" => cfg.roots[0].clone(),
        raw => resolve_existing(cfg, raw)?,
    };
    let max = args["max_results"].as_u64().unwrap_or(30).clamp(1, 100) as usize;

    let found = tokio::task::spawn_blocking(move || {
        let mut results: Vec<String> = Vec::new();
        let mut stack = vec![(start, 0usize)];
        let mut visited = 0usize;
        while let Some((dir, depth)) = stack.pop() {
            let Ok(read) = std::fs::read_dir(&dir) else { continue };
            for entry in read.flatten() {
                visited += 1;
                if visited > MAX_SEARCH_VISIT || results.len() >= max {
                    return results;
                }
                let Ok(kind) = entry.file_type() else { continue };
                if kind.is_symlink() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().to_string();
                if name_matches(&&query, &name) {
                    let tag = if kind.is_dir() { "[folder] " } else { "" };
                    results.push(format!("{tag}{}", display(&entry.path())));
                }
                if kind.is_dir() && depth < MAX_SEARCH_DEPTH {
                    stack.push((entry.path(), depth + 1));
                }
            }
        }
        results
    })
    .await
    .map_err(|e| format!("pencarian gagal: {e}"))?;

    if found.is_empty() {
        Ok(Outcome::Text("Tidak ada hasil.".to_string()))
    } else {
        Ok(Outcome::Text(found.join("\n")))
    }
}

async fn op_read(cfg: &Config, args: &Value) -> Result<Outcome, String> {
    let path = resolve_existing(cfg, arg_str(args, "path"))?;
    let meta = tokio::fs::metadata(&path).await.map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("bukan file".to_string());
    }
    let max_chars = args["max_chars"].as_u64().unwrap_or(8000).clamp(100, 20_000) as usize;
    let file = tokio::fs::File::open(&path).await.map_err(|e| format!("gagal membuka: {e}"))?;
    let mut buf = Vec::new();
    file.take(MAX_READ_BYTES).read_to_end(&mut buf).await.map_err(|e| e.to_string())?;
    if buf.iter().take(2000).any(|b| *b == 0) {
        return Err("file biner, tidak bisa dibaca sebagai teks (pakai send_file)".to_string());
    }
    let text = String::from_utf8_lossy(&buf).to_string();
    let mut out = truncate(&text, max_chars);
    if meta.len() > MAX_READ_BYTES {
        out.push_str("\n...[file lebih besar, hanya bagian awal]");
    }
    Ok(Outcome::Text(out))
}

async fn op_send(cfg: &Config, args: &Value) -> Result<Outcome, String> {
    let path = resolve_existing(cfg, arg_str(args, "path"))?;
    let meta = tokio::fs::metadata(&path).await.map_err(|e| e.to_string())?;
    if !meta.is_file() {
        return Err("bukan file".to_string());
    }
    let limit = cfg.file.max_file_mb.clamp(1, 15) * 1024 * 1024;
    if meta.len() > limit {
        return Err(format!("file terlalu besar ({} MB), batas {} MB", meta.len() / 1024 / 1024, limit / 1024 / 1024));
    }
    let bytes = tokio::fs::read(&path).await.map_err(|e| format!("gagal membaca: {e}"))?;
    let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".into());
    Ok(Outcome::File { name, bytes })
}

async fn op_write(cfg: &Config, args: &Value) -> Result<Outcome, String> {
    if !cfg.file.allow_write {
        return Err("menulis file dimatikan di agent.toml".to_string());
    }
    let content = arg_str(args, "content");
    if content.len() > MAX_WRITE_BYTES {
        return Err("konten terlalu besar".to_string());
    }
    let overwrite = args["overwrite"].as_bool().unwrap_or(false);
    let target = absolute(cfg, arg_str(args, "path"));
    let name = target
        .file_name()
        .map(|n| n.to_os_string())
        .ok_or_else(|| "nama file tidak valid".to_string())?;
    let parent = target.parent().ok_or_else(|| "folder tidak valid".to_string())?;
    let parent = parent
        .canonicalize()
        .map_err(|e| format!("folder tujuan tidak ditemukan: {e}"))?;
    if !within_roots(cfg, &parent) {
        return Err("folder tujuan di luar folder yang diizinkan".to_string());
    }
    let final_path = parent.join(name);
    if final_path.exists() {
        let canon = final_path.canonicalize().map_err(|e| e.to_string())?;
        if !within_roots(cfg, &canon) {
            return Err("file tujuan di luar folder yang diizinkan".to_string());
        }
        if !overwrite {
            return Err("file sudah ada (set overwrite=true kalau memang mau menimpa)".to_string());
        }
    }
    tokio::fs::write(&final_path, content.as_bytes())
        .await
        .map_err(|e| format!("gagal menulis: {e}"))?;
    Ok(Outcome::Text(format!("Tersimpan: {} ({} byte)", display(&final_path), content.len())))
}

/// Penyaring perintah berbahaya. Best-effort, bukan batas keamanan.
fn risky_reason(command: &str) -> Option<String> {
    const TOKENS: &[&str] = &[
        "rm", "del", "erase", "rd", "rmdir", "remove-item", "ri", "format", "format-volume", "diskpart",
        "shutdown", "restart-computer", "stop-computer", "reg", "regedit", "set-executionpolicy",
        "invoke-expression", "iex", "invoke-webrequest", "iwr", "invoke-restmethod", "irm", "curl", "wget",
        "start-process", "saps", "netsh", "schtasks", "taskkill", "stop-process", "kill", "bcdedit",
        "cipher", "sc", "mkfs", "dd", "chmod", "chown", "sudo", "certutil", "bitsadmin", "mshta",
        "rundll32", "wscript", "cscript", "out-file", "set-content", "add-content", "move-item", "mv",
        "rename-item", "copy-item", "cp", "new-service", "set-service", "net", "powershell", "pwsh", "cmd",
    ];
    const SUBSTRINGS: &[&str] = &["encodedcommand", "-enc ", "downloadstring", "frombase64string", "> ", ">>", "|iex"];

    let lower = command.to_lowercase();
    for needle in SUBSTRINGS {
        if lower.contains(needle) {
            return Some(format!("mengandung '{}'", needle.trim()));
        }
    }
    for token in lower.split(|c: char| c.is_whitespace() || matches!(c, ';' | '|' | '&' | '(' | ')' | '`' | '\'' | '"' | '{' | '}' | ',')) {
        let token = token.trim_matches(|c: char| c == '.' || c == '\\' || c == '/');
        let base = token.rsplit(['\\', '/']).next().unwrap_or(token);
        let base = base.strip_suffix(".exe").unwrap_or(base);
        if TOKENS.contains(&base) {
            return Some(format!("memakai '{base}'"));
        }
    }
    None
}

async fn op_run(cfg: &Config, args: &Value) -> Result<Outcome, String> {
    if !cfg.file.allow_shell {
        return Err("menjalankan perintah dimatikan di agent.toml".to_string());
    }
    let command = arg_str(args, "command").trim();
    if command.is_empty() {
        return Err("perintah kosong".to_string());
    }
    if !cfg.file.allow_risky_commands {
        if let Some(reason) = risky_reason(command) {
            return Err(format!(
                "perintah ditolak oleh penyaring keamanan ({reason}). Pemilik laptop bisa mengizinkannya dengan allow_risky_commands = true."
            ));
        }
    }
    let cwd = match arg_str(args, "cwd") {
        "" => cfg.roots[0].clone(),
        raw => resolve_existing(cfg, raw)?,
    };
    let timeout = args["timeout_seconds"].as_u64().unwrap_or(30).clamp(1, 60);

    let mut cmd;
    #[cfg(windows)]
    {
        cmd = tokio::process::Command::new("powershell.exe");
        cmd.args(["-NoProfile", "-NonInteractive", "-Command"]);
        cmd.arg(format!("[Console]::OutputEncoding=[Text.Encoding]::UTF8; {command}"));
        cmd.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    }
    #[cfg(not(windows))]
    {
        cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", command]);
    }
    cmd.current_dir(&cwd)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);

    let child = cmd.spawn().map_err(|e| format!("gagal menjalankan: {e}"))?;
    let output = match tokio::time::timeout(Duration::from_secs(timeout), child.wait_with_output()).await {
        Ok(Ok(out)) => out,
        Ok(Err(e)) => return Err(format!("gagal menunggu perintah: {e}")),
        Err(_) => return Err(format!("perintah melewati batas {timeout} detik dan dihentikan")),
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    Ok(Outcome::Text(format!(
        "exit code: {}\nstdout:\n{}\nstderr:\n{}",
        output.status.code().map(|c| c.to_string()).unwrap_or_else(|| "?".into()),
        truncate(stdout.trim(), MAX_OUTPUT_CHARS),
        truncate(stderr.trim(), MAX_OUTPUT_CHARS / 2),
    )))
}

async fn handle(cfg: &Arc<Config>, op: &str, args: &Value) -> Result<Outcome, String> {
    match op {
        "list_dir" => op_list_dir(cfg, args).await,
        "search_files" => op_search(cfg, args).await,
        "read_text_file" => op_read(cfg, args).await,
        "send_file" => op_send(cfg, args).await,
        "write_text_file" => op_write(cfg, args).await,
        "run_command" => op_run(cfg, args).await,
        other => Err(format!("operasi tidak dikenal: {other}")),
    }
}


// ---------------------------------------------------------------------------
// Layar (hanya lihat)
// ---------------------------------------------------------------------------

const MAX_STREAM: Duration = Duration::from_secs(30 * 60);
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[cfg(windows)]
const SCREEN_PS: &str = r#"
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Windows.Forms, System.Drawing
Add-Type @"
using System.Runtime.InteropServices;
public class Dpi { [DllImport("user32.dll")] public static extern bool SetProcessDPIAware(); }
"@
[void][Dpi]::SetProcessDPIAware()
$fps = __FPS__; $maxw = __W__; $q = __Q__
$codec = [Drawing.Imaging.ImageCodecInfo]::GetImageEncoders() | Where-Object { $_.MimeType -eq 'image/jpeg' }
$ep = New-Object Drawing.Imaging.EncoderParameters(1)
$ep.Param[0] = New-Object Drawing.Imaging.EncoderParameter([Drawing.Imaging.Encoder]::Quality, [long]$q)
$out = [Console]::OpenStandardOutput()
while ($true) {
  $t = Get-Date
  try {
    $b = [Windows.Forms.Screen]::PrimaryScreen.Bounds
    $bmp = New-Object Drawing.Bitmap($b.Width, $b.Height)
    $g = [Drawing.Graphics]::FromImage($bmp)
    $g.CopyFromScreen($b.Location, [Drawing.Point]::Empty, $b.Size)
    $g.Dispose()
    if ($b.Width -gt $maxw) {
      $h = [int]($b.Height * $maxw / $b.Width)
      $s = New-Object Drawing.Bitmap($bmp, $maxw, $h)
      $bmp.Dispose(); $bmp = $s
    }
    $ms = New-Object IO.MemoryStream
    $bmp.Save($ms, $codec, $ep)
    $bmp.Dispose()
    $bytes = [Text.Encoding]::ASCII.GetBytes([Convert]::ToBase64String($ms.ToArray()) + "`n")
    $ms.Dispose()
    $out.Write($bytes, 0, $bytes.Length)
    $out.Flush()
  } catch { Start-Sleep -Seconds 1 }
  $d = [int](1000 / $fps - ((Get-Date) - $t).TotalMilliseconds)
  if ($d -gt 0) { Start-Sleep -Milliseconds $d }
}
"#;

type ScreenSlot = Arc<tokio::sync::Mutex<Option<JoinHandle<()>>>>;

fn screen_command(cfg: &Config, args: &Value) -> Result<tokio::process::Command, String> {
    let fps = args["fps"].as_u64().unwrap_or(2).clamp(1, 4);
    let width = args["width"].as_u64().unwrap_or(1280).clamp(480, 1920);
    let quality = args["quality"].as_u64().unwrap_or(60).clamp(30, 90);

    if let Some(custom) = &cfg.file.screen_command {
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", custom]);
        return Ok(cmd);
    }
    #[cfg(windows)]
    {
        let script = SCREEN_PS
            .replace("__FPS__", &fps.to_string())
            .replace("__W__", &width.to_string())
            .replace("__Q__", &quality.to_string());
        let utf16: Vec<u8> = script.encode_utf16().flat_map(|u| u.to_le_bytes()).collect();
        let encoded = base64::engine::general_purpose::STANDARD.encode(utf16);
        let mut cmd = tokio::process::Command::new("powershell.exe");
        cmd.args(["-NoProfile", "-NonInteractive", "-EncodedCommand", &encoded]);
        cmd.creation_flags(0x0800_0000);
        Ok(cmd)
    }
    #[cfg(not(windows))]
    {
        let _ = (fps, width, quality);
        Err("tangkap layar hanya didukung di Windows".to_string())
    }
}

async fn screen_start(cfg: &Arc<Config>, args: &Value, slot: &ScreenSlot, tx: &mpsc::Sender<Vec<Message>>) -> Result<Outcome, String> {
    if !cfg.file.allow_screen {
        return Err("melihat layar dimatikan di agent.toml (allow_screen)".to_string());
    }
    let mut cmd = screen_command(cfg, args)?;
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);

    let mut guard = slot.lock().await;
    if let Some(old) = guard.take() {
        old.abort();
    }
    let mut child = cmd.spawn().map_err(|e| format!("gagal memulai tangkap layar: {e}"))?;
    let stdout = child.stdout.take().ok_or("stdout tidak tersedia")?;
    let tx = tx.clone();
    log("layar: mulai dibagikan ke app");
    *guard = Some(tokio::spawn(async move {
        let _child = child; // dihentikan saat task di-abort (kill_on_drop)
        let mut lines = BufReader::new(stdout).lines();
        let started = std::time::Instant::now();
        let mut sent = 0u64;
        while let Ok(Some(line)) = lines.next_line().await {
            if started.elapsed() > MAX_STREAM {
                log("layar: batas 30 menit tercapai, berhenti");
                break;
            }
            let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(line.trim()) else { continue };
            if bytes.is_empty() || bytes.len() > MAX_FRAME_BYTES {
                continue;
            }
            // Kalau antrean penuh, frame dibuang (lebih baik lompat daripada tertinggal).
            if tx
                .try_send(vec![Message::Text(json!({ "frame": true }).to_string()), Message::Binary(bytes)])
                .is_ok()
            {
                sent += 1;
            }
        }
        log(&format!("layar: berhenti ({sent} frame terkirim)"));
    }));
    Ok(Outcome::Text("streaming dimulai".to_string()))
}

async fn screen_stop(slot: &ScreenSlot) -> Result<Outcome, String> {
    if let Some(task) = slot.lock().await.take() {
        task.abort();
        log("layar: dihentikan");
    }
    Ok(Outcome::Text("streaming dihentikan".to_string()))
}

// ---------------------------------------------------------------------------
// Koneksi
// ---------------------------------------------------------------------------

fn hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "laptop".to_string())
}

async fn session(cfg: Arc<Config>) -> Result<(), String> {
    let mut request = cfg
        .file
        .server
        .as_str()
        .into_client_request()
        .map_err(|e| format!("alamat server tidak valid: {e}"))?;
    let header = HeaderValue::from_str(&format!("Bearer {}", cfg.file.token)).map_err(|e| e.to_string())?;
    request.headers_mut().insert("Authorization", header);

    let (socket, _) = connect_async(request).await.map_err(|e| format!("gagal terhubung: {e}"))?;
    let (mut sink, mut stream) = socket.split();

    let hello = json!({ "hello": {
        "hostname": hostname(),
        "os": std::env::consts::OS,
        "roots": cfg.file.roots,
        "allow_write": cfg.file.allow_write,
        "allow_shell": cfg.file.allow_shell,
        "allow_screen": cfg.file.allow_screen,
        "version": VERSION,
    }});
    sink.send(Message::Text(hello.to_string())).await.map_err(|e| e.to_string())?;
    log("terhubung ke server");

    let (tx, mut rx) = mpsc::channel::<Vec<Message>>(8);
    let screen: ScreenSlot = Arc::new(tokio::sync::Mutex::new(None));
    let writer = tokio::spawn(async move {
        while let Some(batch) = rx.recv().await {
            for msg in batch {
                if sink.send(msg).await.is_err() {
                    return;
                }
            }
        }
    });

    while let Some(item) = stream.next().await {
        let msg = item.map_err(|e| format!("koneksi putus: {e}"))?;
        let Message::Text(text) = msg else {
            if matches!(msg, Message::Close(_)) {
                break;
            }
            continue;
        };
        let Ok(request) = serde_json::from_str::<Value>(&text) else { continue };
        let Some(id) = request["id"].as_u64() else { continue };
        let op = request["op"].as_str().unwrap_or("").to_string();
        let args = request["args"].clone();
        let cfg = cfg.clone();
        let tx = tx.clone();
        let screen = screen.clone();
        tokio::spawn(async move {
            let summary = format!("{op} {}", truncate(&args.to_string(), 120));
            let result = match op.as_str() {
                "screen_start" => screen_start(&cfg, &args, &screen, &tx).await,
                "screen_stop" => screen_stop(&screen).await,
                _ => handle(&cfg, &op, &args).await,
            };
            let batch = match result {
                Ok(Outcome::Text(result)) => {
                    log(&format!("OK    {summary}"));
                    vec![Message::Text(json!({ "id": id, "ok": true, "result": result }).to_string())]
                }
                Ok(Outcome::File { name, bytes }) => {
                    log(&format!("OK    {summary} ({} byte)", bytes.len()));
                    vec![
                        Message::Text(
                            json!({ "id": id, "ok": true, "binary": true,
                                    "result": { "name": name, "size": bytes.len() } })
                            .to_string(),
                        ),
                        Message::Binary(bytes),
                    ]
                }
                Err(error) => {
                    log(&format!("TOLAK {summary} -> {error}"));
                    vec![Message::Text(json!({ "id": id, "ok": false, "error": error }).to_string())]
                }
            };
            let _ = tx.send(batch).await;
        });
    }

    if let Some(task) = screen.lock().await.take() {
        task.abort();
    }
    writer.abort();
    Ok(())
}

fn load_config() -> Config {
    let path = std::env::args().nth(1).unwrap_or_else(|| "agent.toml".to_string());
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(err) => {
            eprintln!("Tidak bisa membaca {path}: {err}\nSalin agent.example.toml menjadi agent.toml lalu isi.");
            std::process::exit(1);
        }
    };
    let file: FileConfig = match toml::from_str(&raw) {
        Ok(file) => file,
        Err(err) => {
            eprintln!("agent.toml tidak valid: {err}");
            std::process::exit(1);
        }
    };
    if file.token.len() < 24 || file.token.contains("ISI_DENGAN") {
        eprintln!("token di agent.toml belum diisi / terlalu pendek (minimal 24 karakter).");
        std::process::exit(1);
    }
    let mut roots = Vec::new();
    for raw_root in &file.roots {
        match PathBuf::from(raw_root).canonicalize() {
            Ok(path) => roots.push(path),
            Err(err) => eprintln!("[warn] folder diabaikan ({raw_root}): {err}"),
        }
    }
    if roots.is_empty() {
        eprintln!("Tidak ada folder valid di 'roots'. Isi minimal satu folder yang ada.");
        std::process::exit(1);
    }
    Config { file, roots }
}

#[tokio::main]
async fn main() {
    let cfg = Arc::new(load_config());
    log(&format!("Laptop agent v{VERSION}"));
    log(&format!("server : {}", cfg.file.server));
    for root in &cfg.roots {
        log(&format!("folder : {}", display(root)));
    }
    log(&format!(
        "tulis file: {} | perintah: {} | perintah berisiko: {} | lihat layar: {}",
        cfg.file.allow_write, cfg.file.allow_shell, cfg.file.allow_risky_commands, cfg.file.allow_screen
    ));

    let mut delay = 2u64;
    loop {
        let started = std::time::Instant::now();
        match session(cfg.clone()).await {
            Ok(()) => log("koneksi ditutup server"),
            Err(err) => log(&format!("[error] {err}")),
        }
        if started.elapsed() > Duration::from_secs(30) {
            delay = 2;
        }
        log(&format!("mencoba lagi dalam {delay} detik"));
        tokio::time::sleep(Duration::from_secs(delay)).await;
        delay = (delay * 2).min(60);
    }
}
