#!/usr/bin/env bash
set -euo pipefail

# Universal installer for adb-share (works on any Linux distro)
#
# Usage:
#   ./install.sh                          # Install local release binary (or build from source)
#   ./install.sh --system                 # Install to /usr/local/bin (uses sudo if needed)
#   ADB_SHARE_REPO=user/adb-share ./install.sh   # Download latest GitHub Release binary
#   ADB_SHARE_URL=https://.../adb-share ./install.sh  # Download from a direct URL

APP_NAME="adb-share"
DEFAULT_REPO="zenzer0s/adb-share"
INSTALL_DIR="${ADB_SHARE_INSTALL_DIR:-$HOME/.local/bin}"
USE_SUDO=0

for arg in "$@"; do
  case "$arg" in
    --system)
      INSTALL_DIR="/usr/local/bin"
      if [ "$(id -u)" -ne 0 ]; then
        USE_SUDO=1
      fi
      ;;
    -h|--help)
      sed -n '3,10p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "Unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

detect_os() {
  case "$(uname -s)" in
    Linux)  echo "linux" ;;
    Darwin) echo "macos" ;;
    *)
      echo "Unsupported OS: $(uname -s)" >&2
      exit 1
      ;;
  esac
}

detect_arch() {
  local os="$1"
  local arch
  arch="$(uname -m)"
  case "$arch" in
    x86_64|amd64)  echo "x86_64" ;;
    aarch64|arm64)
      if [ "$os" = "macos" ]; then echo "arm64"; else echo "aarch64"; fi
      ;;
    *)
      echo "Unsupported architecture: $arch" >&2
      exit 1
      ;;
  esac
}

download_file() {
  local url="$1"
  local dest="$2"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$url" -o "$dest"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$dest" "$url"
  else
    echo "Error: neither curl nor wget is installed." >&2
    exit 1
  fi
}

install_binary() {
  local src="$1"
  if [ "$USE_SUDO" -eq 1 ]; then
    sudo mkdir -p "$INSTALL_DIR"
    sudo install -m 755 "$src" "$INSTALL_DIR/$APP_NAME"
  else
    mkdir -p "$INSTALL_DIR"
    install -m 755 "$src" "$INSTALL_DIR/$APP_NAME"
  fi
}

SCRIPT_DIR=""
if [ -n "${BASH_SOURCE[0]:-}" ] && [ -f "${BASH_SOURCE[0]}" ]; then
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fi
OS="$(detect_os)"
ARCH="$(detect_arch "$OS")"
TMP_BIN=""
trap 'rm -f "$TMP_BIN"' EXIT

echo "Installing $APP_NAME ($OS-$ARCH) to $INSTALL_DIR..."

if [ -n "${ADB_SHARE_URL:-}" ]; then
  TMP_BIN="$(mktemp)"
  echo "Downloading from $ADB_SHARE_URL..."
  download_file "$ADB_SHARE_URL" "$TMP_BIN"
  install_binary "$TMP_BIN"
elif [ -n "$SCRIPT_DIR" ] && [ -x "$SCRIPT_DIR/target/x86_64-unknown-linux-musl/release/$APP_NAME" ] && [ "$ARCH" = "x86_64" ]; then
  echo "Using local static musl release binary..."
  install_binary "$SCRIPT_DIR/target/x86_64-unknown-linux-musl/release/$APP_NAME"
elif [ -n "$SCRIPT_DIR" ] && [ -x "$SCRIPT_DIR/target/release/$APP_NAME" ]; then
  echo "Using local release binary..."
  install_binary "$SCRIPT_DIR/target/release/$APP_NAME"
else
  REPO="${ADB_SHARE_REPO:-$DEFAULT_REPO}"
  VERSION="${ADB_SHARE_VERSION:-latest}"
  if [ "$VERSION" = "latest" ]; then
    URL="https://github.com/${REPO}/releases/latest/download/${APP_NAME}-${OS}-${ARCH}"
  else
    URL="https://github.com/${REPO}/releases/download/${VERSION}/${APP_NAME}-${OS}-${ARCH}"
  fi
  TMP_BIN="$(mktemp)"
  echo "Downloading $URL..."
  download_file "$URL" "$TMP_BIN"
  install_binary "$TMP_BIN"
fi

echo ""
echo "Installed successfully: $INSTALL_DIR/$APP_NAME"
"$INSTALL_DIR/$APP_NAME" --version

case ":$PATH:" in
  *":$INSTALL_DIR:"*) ;;
  *)
    echo ""
    echo "NOTE: $INSTALL_DIR is not in your PATH. Add this to your ~/.bashrc or ~/.zshrc:"
    echo "  export PATH=\"$INSTALL_DIR:\$PATH\""
    ;;
esac
