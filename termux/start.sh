#!/data/data/com.termux/files/usr/bin/bash
# Jalankan server dan hidupkan ulang otomatis kalau berhenti.
cd "$(dirname "$0")"
command -v termux-wake-lock >/dev/null && termux-wake-lock
if [ ! -f .env ]; then
  echo "Belum ada .env. Jalankan: bash buat-env.sh"
  exit 1
fi
while true; do
  ./ai-assistant >> server.log 2>&1
  echo "[$(date)] server berhenti, mulai ulang 5 detik lagi" >> server.log
  sleep 5
done
