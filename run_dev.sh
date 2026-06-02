#!/usr/bin/env bash
# Start the API locally without relying on /usr/bin/python3 (Xcode license).
set -euo pipefail
cd "$(dirname "$0")"

PYTHON=""
for candidate in \
  "${PYTHON_BIN:-}" \
  ./.venv/bin/python \
  /opt/homebrew/bin/python3.12 \
  /opt/homebrew/bin/python3.11 \
  /opt/homebrew/bin/python3 \
  /usr/local/bin/python3.12 \
  /usr/local/bin/python3.11 \
  /usr/local/bin/python3; do
  if [ -n "$candidate" ] && [ -x "$candidate" ]; then
    if "$candidate" -c "import sys; print(sys.version)" >/dev/null 2>&1; then
      PYTHON="$candidate"
      break
    fi
  fi
done

if [ -z "$PYTHON" ]; then
  echo "No working Python found."
  echo ""
  echo "Option A — accept Xcode license (enables /usr/bin/python3):"
  echo "  sudo xcodebuild -license accept"
  echo ""
  echo "Option B — install Homebrew Python:"
  echo "  brew install python@3.11"
  echo "  ./run_dev.sh"
  echo ""
  echo "Option C — create a venv with Homebrew Python:"
  echo "  /opt/homebrew/bin/python3 -m venv .venv"
  echo "  .venv/bin/pip install -r requirements.txt"
  echo "  ./run_dev.sh"
  exit 1
fi

if [ ! -d .venv ]; then
  echo "Creating virtualenv with $PYTHON ..."
  "$PYTHON" -m venv .venv
fi

if ! .venv/bin/python -c "import flask" 2>/dev/null; then
  echo "Installing dependencies ..."
  .venv/bin/pip install -q -r requirements.txt
fi

export USE_LOCAL_STORE="${USE_LOCAL_STORE:-1}"
export SERVER_HOST="${SERVER_HOST:-0.0.0.0}"
export SERVER_PORT="${SERVER_PORT:-5002}"
export CORS_ORIGINS="${CORS_ORIGINS:-http://localhost:3000,http://127.0.0.1:3000}"

if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  source .env
  set +a
fi

echo "Using $(.venv/bin/python --version) — storage: USE_LOCAL_STORE=$USE_LOCAL_STORE"
echo "API: http://localhost:${SERVER_PORT}"
exec .venv/bin/python server.py
