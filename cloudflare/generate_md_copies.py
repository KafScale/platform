#!/usr/bin/env python3
"""Regenerate agent-md/*.html wrappers that Jekyll publishes as /path/index.md.

Run from the gh-pages branch root. The homepage markdown is agent-md/home.html
and is maintained by hand (the Jekyll homepage source is HTML). Other pages
are copied from the matching Jekyll source, with front matter stripped and a
short title/canonical header added. sitemap: false keeps them out of sitemap.xml.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SITE = "https://kafscale.io"
AGENT = ROOT / "agent-md"


def parse_fm(text: str) -> tuple[dict[str, str], str]:
    if not text.startswith("---"):
        return {}, text
    parts = text.split("---", 2)
    if len(parts) < 3:
        return {}, text
    data: dict[str, str] = {}
    for line in parts[1].splitlines():
        m = re.match(r"^([A-Za-z0-9_]+):\s*(.*)$", line)
        if m:
            key, val = m.group(1), m.group(2).strip()
            if val[:1] in {"'", '"'} and val[-1:] == val[:1] and len(val) >= 2:
                val = val[1:-1]
            data[key] = val
    return data, parts[2].lstrip("\n")


def pretty_permalink(path: Path) -> str:
    if path.name == "index.md" and path.parent == ROOT:
        return "/"
    return f"/{path.stem}/"


def header(title: str, description: str, canonical: str, redirect_to: str = "") -> str:
    lines: list[str] = []
    if title:
        lines += [f"# {title}", ""]
    if description:
        lines += [f"> {description}", ""]
    lines.append(f"Canonical page: {canonical}")
    if redirect_to:
        target = redirect_to if redirect_to.startswith("http") else SITE + redirect_to
        lines.append(f"This page redirects to: {target}")
    lines.append("")
    return "\n".join(lines)


def slug_for(permalink: str) -> str:
    return permalink.strip("/").replace("/", "-") or "home"


def main() -> None:
    AGENT.mkdir(exist_ok=True)
    sources = list(ROOT.glob("*.md")) + list((ROOT / "_docs").glob("*.md"))
    kept_home = AGENT / "home.html"
    home_text = kept_home.read_text() if kept_home.exists() else ""
    # Recreate non-home wrappers only. Leave home.html alone if present.
    for src in sorted(sources):
        fm, body = parse_fm(src.read_text())
        permalink = fm.get("permalink") or pretty_permalink(src)
        if permalink == "/":
            continue
        content = header(
            fm.get("title", ""),
            fm.get("description", ""),
            SITE + permalink,
            fm.get("redirect_to", ""),
        )
        if body.strip():
            content += body.lstrip()
        if not content.endswith("\n"):
            content += "\n"
        dest = AGENT / f"{slug_for(permalink)}.html"
        dest.write_text(
            "---\nlayout: null\nsitemap: false\n"
            f"permalink: {permalink}index.md\n---\n{content}",
            encoding="utf-8",
        )
        print(f"{dest.relative_to(ROOT)} -> {permalink}index.md")
    if home_text:
        kept_home.write_text(home_text, encoding="utf-8")
        print("left agent-md/home.html unchanged")


if __name__ == "__main__":
    main()
