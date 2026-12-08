#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ -x "$ROOT_DIR/.venv/bin/ruff" ]]; then
  RUFF_BIN="$ROOT_DIR/.venv/bin/ruff"
elif command -v ruff >/dev/null 2>&1; then
  RUFF_BIN="$(command -v ruff)"
else
  echo "[pre-commit] ERROR: ruff is required but not found in .venv/bin/ruff or PATH." >&2
  exit 1
fi

if [[ -x "$ROOT_DIR/.venv/bin/python" ]]; then
  PY_BIN="$ROOT_DIR/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
  PY_BIN="$(command -v python3)"
else
  echo "[pre-commit] ERROR: python3 is required but not found." >&2
  exit 1
fi

echo "[pre-commit] Running Ruff critical runtime checks (F821,F822,F823,F811,F402,F601,F602,F632,B023)..."
"$RUFF_BIN" check --select F821,F822,F823,F811,F402,F601,F602,F632,B023 src tests scripts

echo "[pre-commit] Compiling Python sources (py_compile)..."
mapfile -t PY_FILES < <(find src tests scripts -name '*.py' | sort)
if [[ ${#PY_FILES[@]} -gt 0 ]]; then
  "$PY_BIN" -m py_compile "${PY_FILES[@]}"
fi

if [[ "${1:-}" == "--full" ]]; then
  echo "[pre-commit] Running full pytest suite..."
  "$PY_BIN" -m pytest -q
fi

echo "[pre-commit] All checks passed."
