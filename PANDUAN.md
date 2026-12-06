# Panduan: server di HP (Termux) + laptop Windows

Alur besar: build otomatis di GitHub, server jalan di HP Cubot lewat Termux, semua perangkat tersambung lewat Tailscale (jaringan privat gratis), agent jalan di laptop.

## 1. Taruh kode di GitHub dan build

1. Buat repo baru di github.com (boleh publik; tidak ada rahasia di dalamnya, `.env` dan `agent.toml` sudah di `.gitignore`).
2. Upload seluruh isi folder ini ke repo, branch `main`. Cara gampang: halaman repo, Add file, Upload files, seret semua isi folder (termasuk folder `.github`). Atau pakai `git init`, `git add .`, `git commit`, `git push`.
3. Buka tab **Actions**. Build jalan sendiri (sekitar 10 sampai 20 menit pertama).
4. Kalau semua hijau, di halaman repo muncul **Releases, Build terbaru** berisi:
   - `assistant-android-arm64.tar.gz` dan `assistant-android-armv7.tar.gz`
   - `laptop-agent-windows.zip`
5. Kalau ada langkah merah, kirim gue teks error-nya. Build Android dan Windows belum pernah gue jalankan sendiri (di sini cuma bisa Linux), jadi kemungkinan ada yang perlu dibetulkan.

## 2. HP Cubot (server)

1. Pasang dari **F-Droid** (bukan Play Store): **Termux** dan **Termux:Boot**. Buka Termux:Boot sekali.
2. Pengaturan Android: Baterai, aplikasi Termux dan Termux:Boot, pilih **Tidak dibatasi / jangan optimalkan**. Kunci aplikasi di recent apps kalau ada opsinya.
3. Di Termux:
   ```bash
   pkg install -y curl
   curl -fL https://raw.githubusercontent.com/USERNAME/REPO/main/termux/install.sh -o install.sh
   bash install.sh USERNAME/REPO
   cd ~/assistant
   bash buat-env.sh     # PIN boleh dikosongkan, isi API key; catat token yang ditampilkan
   bash start.sh
   ```
   Ganti `USERNAME/REPO` dengan repo lo. Tidak perlu root.
4. Setelah itu server hidup otomatis tiap HP menyala (lewat Termux:Boot). HP sebaiknya dicolok charger terus; baterai yang menggembung itu bahaya, jangan dibiarkan panas.

## 3. Tailscale

1. Daftar di tailscale.com (login Google/GitHub), gratis.
2. Pasang aplikasi Tailscale di **HP Cubot, HP utama lo, dan laptop**, login akun yang sama.
3. Catat IP Tailscale HP Cubot (berbentuk `100.x.y.z`, terlihat di aplikasi).
4. Catatan: Android hanya memberi satu slot VPN. Tailscale di HP utama akan bentrok dengan VPN lain.

Alamat app: `http://100.x.y.z:7860` dari perangkat mana pun yang tersambung Tailscale. Lalu lintas terenkripsi oleh Tailscale, jadi `http://` di sini aman.

## 4. Mikrofon (Live Talk) lewat HTTP

Chrome hanya mengizinkan mikrofon di HTTPS. Untuk alamat Tailscale kita beri pengecualian di tiap perangkat:

1. Chrome, buka `chrome://flags/#unsafely-treat-insecure-origin-as-secure`
2. Isi kotak dengan `http://100.x.y.z:7860`, ubah ke **Enabled**, **Relaunch**.
3. Buka alamat itu, login, izinkan mikrofon.

Ini cara tidak resmi dan belum gue uji di perangkat lo. Kalau fitur "install PWA" tidak muncul, pakai saja sebagai tab biasa atau pintasan.

Cara pakai suara: tekan tombol Live Talk, lalu mulai kalimat dengan "Hei Vana" atau "Hei Van". Ucapan tanpa kata itu diabaikan. Ini hanya pemicu, bukan kunci pengaman.

Tanpa PIN, yang menjaga app hanyalah Tailscale. Kalau mau WiFi rumah juga tak bisa menjangkau server, tambahkan `BIND_ADDR=100.x.y.z` (IP Tailscale HP) di `~/assistant/.env`, lalu pastikan Tailscale sudah nyala sebelum server dijalankan.

## 5. Laptop Windows (agent)

1. Unduh `laptop-agent-windows.zip` dari Releases, ekstrak ke folder tetap, misalnya `C:\LaptopAgent`.
2. Salin `agent.example.toml` jadi `agent.toml`, lalu isi:
   - `server`: `ws://100.x.y.z:7860/agent/ws`
   - `token`: token dari langkah `buat-env.sh`
   - `roots`: folder yang boleh diakses (pakai tanda kutip tunggal)
   - `allow_write`, `allow_shell`: biarkan `false` dulu
   - `allow_screen`: `true` kalau mau melihat layar laptop dari tab Laptop
3. Klik dua kali `jalankan-agent.bat`. Harus muncul "terhubung ke server".
4. Di app, tab **Laptop**: status jadi "Terhubung, akses dimatikan". Tekan **Nyalakan**.
5. Mau lihat layar? Di tab Laptop tekan **Lihat layar** (butuh `allow_screen = true` dan akses laptop menyala).
6. Coba di chat: "cari file laporan di laptop dan kirim ke gue".
7. Biar jalan sendiri saat Windows menyala: Win+R, ketik `shell:startup`, taruh pintasan `jalankan-tersembunyi.vbs` di situ.

Windows SmartScreen bisa memperingatkan karena exe tidak ditandatangani. Itu normal untuk build sendiri; pilih More info, Run anyway kalau lo percaya (kodenya ada di folder `agent/`).

## Kalau ada masalah

| Gejala | Cek |
|---|---|
| Agent "gagal terhubung" | Tailscale nyala di laptop dan HP? IP benar? `bash start.sh` jalan di Termux? |
| 401 di log agent | Token di `agent.toml` beda dengan `AGENT_TOKEN` di `~/assistant/.env` |
| Tab Laptop "Belum siap" | `AGENT_TOKEN` kosong, atau PIN kosong tanpa `OPEN_ACCESS_LAPTOP=1`, atau PIN kurang dari 8 karakter |
| Server mati sendiri | Optimasi baterai Termux belum dimatikan, atau HP kepanasan |
| Log server | `tail -f ~/assistant/server.log` |
| Lihat siapa yang ditolak | `agent.log` di folder agent |
