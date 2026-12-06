# AI Assistant (Rust + PWA)

Asisten AI pribadi 24 jam. Backend Rust (Axum + SQLite), frontend HTML/CSS/JS biasa (PWA), dengan Live Talk suara dan akses ke laptop Windows (baca/kirim file, opsional tulis file dan jalankan perintah).

Server dirancang jalan di HP Android lewat Termux. Cara lengkap: **PANDUAN.md**.

## Isi

| Folder | Fungsi |
|---|---|
| `src/` | Server (Axum, SQLite, relay WebSocket, tool-calling AI) |
| `static/` | Frontend PWA |
| `agent/` | Agent laptop Windows (menyambung ke server) |
| `termux/` | Skrip pasang dan jalan di Termux |
| `.github/workflows/build.yml` | Build otomatis (Android ARM64/ARMv7, agent Windows) |

## Environment server

| Nama | Wajib | Keterangan |
|---|---|---|
| `APP_PIN` | tidak | PIN login. Kosong = tanpa login. Untuk akses laptop: minimal 8 karakter, atau kosongkan dan set `OPEN_ACCESS_LAPTOP=1`. |
| `OPEN_ACCESS_LAPTOP` | tidak | `1` = izinkan akses laptop saat `APP_PIN` kosong. |
| `BIND_ADDR` | tidak | IP pendengar server, default `0.0.0.0`. |
| `OPENROUTER_API_KEY` / `GROQ_API_KEY` | salah satu | Provider AI (OpenRouter `:free`, fallback Groq). |
| `AGENT_TOKEN` | untuk laptop | Minimal 24 karakter acak. Kosong berarti fitur laptop mati. |
| `DB_PATH` | tidak | Default `assistant.db`. |
| `PORT` | tidak | Default `7860`. |

## Kata panggil

Di tab Live Talk, asisten (**Vana**) hanya menjawab kalau kalimatmu mengandung "Hei Vana" atau "Hei Van", misalnya "hei Vana, buka folder dokumen". Ucapan tanpa kata itu diabaikan. Kata panggil ini **bukan pengaman**: siapa pun yang bisa mengetik di app atau menjangkau server tetap bisa memakainya. Pengamannya adalah Tailscale (hanya perangkat lo yang bisa menjangkau server).

## Akses laptop: cara kerja dan batasnya

- Laptop menyambung **keluar** ke server (WebSocket). Tidak ada port yang dibuka di laptop.
- Saklar akses di tab **Laptop** default **mati**. Kalau dimatikan, AI langsung kehilangan akses (juga di tengah proses).
- Baca, cari, dan kirim file dibatasi ke folder `roots` di `agent.toml`. File yang dikirim otomatis muncul di chat sebagai lampiran (disimpan di server 24 jam).
- Lihat layar (`allow_screen = true`) menampilkan seluruh layar utama laptop secara live di tab Laptop (sekitar 2 gambar per detik, hanya melihat). Semua yang terbuka di layar ikut terlihat, termasuk password. Streaming berhenti otomatis kalau tab ditutup, saklar dimatikan, atau 30 menit berlalu. Tidak ada kontrol mouse/keyboard.
- Tulis file hanya jalan kalau `allow_write = true`.
- **Perintah (`allow_shell = true`) TIDAK dibatasi oleh `roots`.** PowerShell bisa menyentuh apa saja yang bisa disentuh akun Windows lo. Ada penyaring kata berbahaya (hapus, format, shutdown, download, redirect, dll), tapi itu penyaring sederhana dan bisa dilewati. Nyalakan hanya kalau lo paham risikonya.
- Isi file dan output perintah dianggap data, bukan perintah, tapi model AI tetap bisa terkecoh prompt injection. Jangan minta AI membaca file dari sumber tak tepercaya sambil `allow_shell` nyala.
- Percobaan PIN/token salah dibatasi 8 kali per menit.
- Tanpa PIN, siapa pun yang bisa menjangkau alamat server bisa menyuruh AI memakai laptop lo. Server mendengarkan semua jaringan secara default, jadi perangkat lain di WiFi rumah juga bisa menjangkaunya. Isi `BIND_ADDR` dengan IP Tailscale HP untuk menutup itu.

## Jalankan lokal (uji coba)

```bash
APP_PIN=pinyangpanjang1 AGENT_TOKEN=$(openssl rand -hex 24) GROQ_API_KEY=... cargo run --release
# buka http://localhost:7860
```
