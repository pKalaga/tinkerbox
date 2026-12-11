#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RAN=0

while IFS= read -r test_dir; do
  echo "==> Python tests in ${test_dir#"${ROOT_DIR}/"}"
  (cd "$test_dir" && python3 -m unittest discover -s . -p "test_*.py" -v)
  RAN=$((RAN + 1))
done < <(find "${ROOT_DIR}/snippets" -type f -name "test_*.py" -exec dirname {} \; | sort -u)

if command -v go >/dev/null 2>&1; then
  while IFS= read -r mod_dir; do
    echo "==> Go tests in ${mod_dir#"${ROOT_DIR}/"}"
    (cd "$mod_dir" && go test -v ./...)
    RAN=$((RAN + 1))
  done < <(find "${ROOT_DIR}/snippets" -type f -name "go.mod" -exec dirname {} \; | sort -u)
fi

if [[ "$RAN" -eq 0 ]]; then
  echo "No snippet test suites found."
else
  echo "All ${RAN} snippet test suite(s) passed."
fi
