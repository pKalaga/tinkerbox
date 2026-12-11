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
  GO_TEST_FLAGS=(-v -count=1)
  if command -v gcc >/dev/null 2>&1 || command -v clang >/dev/null 2>&1; then
    GO_TEST_FLAGS+=(-race)
  fi
  while IFS= read -r mod_dir; do
    echo "==> Go tests in ${mod_dir#"${ROOT_DIR}/"}"
    (cd "$mod_dir" && go vet ./... && go test "${GO_TEST_FLAGS[@]}" ./...)
    RAN=$((RAN + 1))
  done < <(find "${ROOT_DIR}/snippets" -type f -name "go.mod" -exec dirname {} \; | sort -u)
fi

if [[ "$RAN" -eq 0 ]]; then
  echo "No snippet test suites found."
else
  echo "All ${RAN} snippet test suite(s) passed."
fi
