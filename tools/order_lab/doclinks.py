"""Keep the `#Lnn` code links in the walkthroughs pointing at the right line.

A code link names the text it points at in its Markdown title:

    [OrderRepo.place](../../services/order/app/v1/orders/repo.py#L154 "find: async def place(")

This script finds that text in the file and rewrites the line number. Run it
after code moves; `--check` exits 1 when a link is stale or its text is gone,
so CI can catch drift. Standard library only.

    python3 tools/order_lab/doclinks.py            # fix every walkthrough
    python3 tools/order_lab/doclinks.py --check    # report only
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DEFAULT = [
    ROOT / "docs" / "order-flow-walkthrough.md",
    *sorted((ROOT / "docs" / "walkthroughs").glob("*.md")),
]
LINK = re.compile(
    r'\]\((?P<path>[^)\s#]+)(?:#L(?P<line>\d+))?\s+"find: (?P<find>(?:[^"\\]|\\.)+)"\)'
)


def resolve(doc: Path, text: str) -> tuple[str, list[tuple[str, str]]]:
    """Returns the fixed text and (kind, message) problems; kind is "stale" or "broken"."""
    problems: list[tuple[str, str]] = []

    def fix(m: re.Match[str]) -> str:
        target = (doc.parent / m["path"]).resolve()
        needle = m["find"].replace('\\"', '"')
        try:
            lines = target.read_text(encoding="utf-8").splitlines()
        except OSError:
            problems.append(("broken", f"{doc.name}: missing file {m['path']}"))
            return m[0]
        line = next((i for i, text in enumerate(lines, 1) if needle in text), None)
        if line is None:
            problems.append(("broken", f"{doc.name}: {m['path']} has no line with {needle!r}"))
            return m[0]
        if m["line"] != str(line):
            problems.append(
                ("stale", f"{doc.name}: {m['path']} {needle!r} L{m['line']} -> L{line}")
            )
        return f']({m["path"]}#L{line} "find: {m["find"]}")'

    return LINK.sub(fix, text), problems


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("docs", nargs="*", type=Path)
    parser.add_argument("--check", action="store_true", help="report, do not write")
    args = parser.parse_args()
    stale = missing = 0
    for doc in args.docs or DEFAULT:
        text = doc.read_text(encoding="utf-8")
        new, problems = resolve(doc, text)
        for _, message in problems:
            print(message)
        # Counted by kind, not by message text: a find string may contain "missing".
        missing += sum(kind == "broken" for kind, _ in problems)
        stale += sum(kind == "stale" for kind, _ in problems)
        if not args.check and new != text:
            doc.write_text(new, encoding="utf-8")
    print(f"{stale} stale, {missing} broken" + ("" if args.check else " (stale ones fixed)"))
    return 1 if missing or (args.check and stale) else 0


if __name__ == "__main__":
    sys.exit(main())
