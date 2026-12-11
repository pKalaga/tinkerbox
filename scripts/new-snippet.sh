#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
VALID_CATEGORIES="systems tooling frontend algorithms architecture ai-agents"

usage() {
  cat <<EOF
Usage:
  ./scripts/new-snippet.sh <category> <slug> "<Title>" [language] [summary]

Categories:
  systems | tooling | frontend | algorithms | architecture | ai-agents

Example:
  ./scripts/new-snippet.sh systems consistent-hashing "Consistent Hashing Ring" Python "Minimal hash ring with virtual nodes and key rebalancing."
EOF
}

if [[ $# -lt 3 ]]; then
  usage
  exit 1
fi

CATEGORY="$1"
RAW_SLUG="$2"
TITLE="$3"
LANGUAGE="${4:-Python}"
SUMMARY="${5:-Small focused experiment exploring ${TITLE}.}"
DATE="$(date +%Y-%m-%d)"

if ! grep -qw "$CATEGORY" <<< "$VALID_CATEGORIES"; then
  echo "Error: invalid category '$CATEGORY'. Choose one of: $VALID_CATEGORIES" >&2
  exit 1
fi

SLUG="$(echo "$RAW_SLUG" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9]+/-/g; s/^-+|-+$//g')"
if [[ -z "$SLUG" ]]; then
  echo "Error: slug resolved to empty string." >&2
  exit 1
fi

TARGET_DIR="${ROOT_DIR}/snippets/${CATEGORY}/${SLUG}"
if [[ -e "$TARGET_DIR" ]]; then
  echo "Error: snippet directory already exists: $TARGET_DIR" >&2
  exit 1
fi

mkdir -p "$TARGET_DIR"

LANG_LOWER="$(echo "$LANGUAGE" | tr '[:upper:]' '[:lower:]')"
case "$LANG_LOWER" in
  python|py)
    MAIN_FILE="main.py"
    RUN_CMD="python3 main.py"
    cat > "${TARGET_DIR}/${MAIN_FILE}" <<'PYEOF'
"""Snippet entrypoint."""


def main() -> None:
    print("Hello from tinkerbox!")


if __name__ == "__main__":
    main()
PYEOF
    ;;
  go|golang)
    MAIN_FILE="main.go"
    RUN_CMD="go run main.go"
    cat > "${TARGET_DIR}/${MAIN_FILE}" <<'GOEOF'
package main

import "fmt"

func main() {
	fmt.Println("Hello from tinkerbox!")
}
GOEOF
    ;;
  typescript|ts)
    MAIN_FILE="index.ts"
    RUN_CMD="npx tsx index.ts"
    cat > "${TARGET_DIR}/${MAIN_FILE}" <<'TSEOF'
export function main(): void {
  console.log("Hello from tinkerbox!");
}

main();
TSEOF
    ;;
  javascript|js)
    MAIN_FILE="index.js"
    RUN_CMD="node index.js"
    cat > "${TARGET_DIR}/${MAIN_FILE}" <<'JSEOF'
console.log("Hello from tinkerbox!");
JSEOF
    ;;
  bash|sh|shell)
    MAIN_FILE="run.sh"
    RUN_CMD="bash run.sh"
    cat > "${TARGET_DIR}/${MAIN_FILE}" <<'SHEOF'
#!/usr/bin/env bash
set -euo pipefail

echo "Hello from tinkerbox!"
SHEOF
    chmod +x "${TARGET_DIR}/${MAIN_FILE}"
    ;;
  *)
    MAIN_FILE="notes.md"
    RUN_CMD="# Add run instructions here"
    touch "${TARGET_DIR}/${MAIN_FILE}"
    ;;
esac

cat > "${TARGET_DIR}/README.md" <<EOF
---
title: ${TITLE}
category: ${CATEGORY}
language: ${LANGUAGE}
date: ${DATE}
summary: ${SUMMARY}
tags: [${CATEGORY}, ${LANG_LOWER}]
---

# ${TITLE}

> ${SUMMARY}

## Why / Problem

Describe what this snippet investigates or solves.

## Approach

Capture the core design choices, edge cases, and trade-offs.

## Run & Test

\`\`\`bash
cd snippets/${CATEGORY}/${SLUG}
${RUN_CMD}
\`\`\`

## Key Takeaways

- ...
EOF

python3 "${ROOT_DIR}/scripts/sync-index.py"
echo "Created snippet: snippets/${CATEGORY}/${SLUG}/ (${MAIN_FILE} + README.md)"
