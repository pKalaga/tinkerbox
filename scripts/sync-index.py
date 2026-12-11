#!/usr/bin/env python3
"""Sync the Snippet Index table in README.md from snippets/*/*/README.md frontmatter."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SNIPPETS_DIR = ROOT / "snippets"
README_PATH = ROOT / "README.md"

START_MARKER = "<!-- SNIPPET_INDEX:START -->"
END_MARKER = "<!-- SNIPPET_INDEX:END -->"
FRONTMATTER_RE = re.compile(r"\A---\s*\n(.*?)\n---\s*\n", re.DOTALL)


def parse_frontmatter(text: str) -> dict[str, str]:
    match = FRONTMATTER_RE.match(text)
    if not match:
        return {}
    data: dict[str, str] = {}
    for line in match.group(1).splitlines():
        line = line.strip()
        if not line or line.startswith("#") or ":" not in line:
            continue
        key, value = line.split(":", 1)
        data[key.strip().lower()] = value.strip().strip('"').strip("'")
    return data


def escape_cell(value: str) -> str:
    return value.replace("|", "\\|").replace("\n", " ").strip()


def collect_snippets() -> list[dict[str, str]]:
    entries: list[dict[str, str]] = []
    if not SNIPPETS_DIR.exists():
        return entries

    for readme in sorted(SNIPPETS_DIR.glob("*/*/README.md")):
        meta = parse_frontmatter(readme.read_text(encoding="utf-8"))
        if not meta.get("title"):
            continue
        rel_dir = readme.parent.relative_to(ROOT).as_posix()
        entries.append(
            {
                "date": meta.get("date", "—"),
                "title": meta["title"],
                "category": meta.get("category", readme.parent.parent.name),
                "language": meta.get("language", "—"),
                "summary": meta.get("summary", ""),
                "path": rel_dir,
            }
        )

    entries.sort(key=lambda item: (item["date"], item["title"].lower()), reverse=True)
    return entries


def render_table(entries: list[dict[str, str]]) -> str:
    if not entries:
        return "_No snippets indexed yet. Run `./scripts/new-snippet.sh` to scaffold one._"

    lines = [
        "| Date | Snippet | Category | Language | Summary |",
        "| :--- | :--- | :--- | :--- | :--- |",
    ]
    for item in entries:
        link = f"[{escape_cell(item['title'])}]({item['path']}/)"
        lines.append(
            f"| `{escape_cell(item['date'])}` | {link} | `{escape_cell(item['category'])}` | "
            f"`{escape_cell(item['language'])}` | {escape_cell(item['summary'])} |"
        )
    return "\n".join(lines)


def update_readme(check_only: bool) -> int:
    readme_text = README_PATH.read_text(encoding="utf-8")
    if START_MARKER not in readme_text or END_MARKER not in readme_text:
        print(f"Missing index markers in {README_PATH}", file=sys.stderr)
        return 2

    entries = collect_snippets()
    table = render_table(entries)
    pattern = re.compile(
        rf"{re.escape(START_MARKER)}.*?{re.escape(END_MARKER)}",
        re.DOTALL,
    )
    updated = pattern.sub(f"{START_MARKER}\n{table}\n{END_MARKER}", readme_text, count=1)

    if check_only:
        if updated != readme_text:
            print("README.md snippet index is out of date. Run: python3 scripts/sync-index.py", file=sys.stderr)
            return 1
        print(f"OK: README.md snippet index is up to date ({len(entries)} snippet(s)).")
        return 0

    README_PATH.write_text(updated, encoding="utf-8")
    print(f"Synced README.md snippet index ({len(entries)} snippet(s)).")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Sync tinkerbox README snippet index.")
    parser.add_argument("--check", action="store_true", help="Exit non-zero if README.md is out of date.")
    args = parser.parse_args()
    return update_readme(check_only=args.check)


if __name__ == "__main__":
    raise SystemExit(main())
