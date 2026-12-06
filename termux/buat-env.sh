#!/data/data/com.termux/files/usr/bin/bash
# Membuat file .env (PIN, API key, token agent acak).
cd "$(dirname "$0")"
if [ -f .env ]; then
  echo ".env sudah ada. Hapus dulu kalau mau dibuat ulang: rm .env"
  exit 1
fi

echo "PIN login: kosongkan (Enter) untuk TANPA PIN. Keamanan lalu bergantung pada Tailscale."
read -r -p "PIN login (kosong, atau minimal 8 karakter): " PIN
while [ -n "$PIN" ] && { [ ${#PIN} -lt 8 ] || [ "$PIN" = "1234" ]; }; do
  read -r -p "PIN minimal 8 karakter (atau kosongkan): " PIN
done
OPEN=""
if [ -z "$PIN" ]; then
  read -r -p "Izinkan akses laptop tanpa PIN? (y/N): " YN
  case "$YN" in y|Y) OPEN="1" ;; esac
fi
read -r -p "OPENROUTER_API_KEY (boleh kosong): " OR
read -r -p "GROQ_API_KEY (boleh kosong): " GQ
TOKEN="$(openssl rand -hex 24)"

umask 077
cat > .env <<ENVEOF
APP_PIN=$PIN
OPENROUTER_API_KEY=$OR
GROQ_API_KEY=$GQ
AGENT_TOKEN=$TOKEN
OPEN_ACCESS_LAPTOP=$OPEN
PORT=7860
ENVEOF

echo
echo ".env dibuat. Token agent laptop (salin ke agent.toml di laptop, baris token):"
echo
echo "  $TOKEN"
echo
