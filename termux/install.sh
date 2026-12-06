#!/data/data/com.termux/files/usr/bin/bash
# Pasang atau perbarui AI Assistant di Termux.
# Pemakaian: bash install.sh USERNAME/NAMA-REPO
set -e
REPO="${1:-}"
if [ -z "$REPO" ]; then
  echo "Pemakaian: bash install.sh USERNAME/NAMA-REPO"
  exit 1
fi

pkg install -y curl tar openssl-tool >/dev/null

case "$(uname -m)" in
  aarch64) ARCH=arm64 ;;
  *)       ARCH=armv7 ;;
esac
echo "Arsitektur: $(uname -m) -> paket $ARCH"

cd "$HOME"
curl -fL -o assistant.tar.gz "https://github.com/$REPO/releases/download/latest/assistant-android-$ARCH.tar.gz"

mkdir -p assistant
# Simpan .env dan database lama, ganti sisanya.
tar -xzf assistant.tar.gz -C assistant --strip-components=1
rm assistant.tar.gz
chmod +x assistant/ai-assistant assistant/*.sh

mkdir -p "$HOME/.termux/boot"
cp assistant/boot/start-assistant "$HOME/.termux/boot/start-assistant"
chmod +x "$HOME/.termux/boot/start-assistant"

echo
echo "Selesai. Langkah berikut:"
echo "  cd ~/assistant && bash buat-env.sh   (isi PIN dan API key, sekali saja)"
echo "  bash start.sh                         (jalankan server)"
