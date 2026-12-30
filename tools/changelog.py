#!/usr/bin/env python3
"""The changelog's two commands (changelog.d/README.md says what a note is).

  tools/changelog.py fold <version> [<date>]   the notes of changelog.d/ become the version's section
                                               at the top of CHANGELOG.md, and their files are removed
  tools/changelog.py section <version>         prints the version's section; fails where CHANGELOG.md
                                               has none, or one that says nothing

The date is YYYY-MM-DD; without one it is today's, in UTC.
"""
import datetime
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
CHANGELOG = ROOT / "CHANGELOG.md"
TITLE = "# Changelog\n\n"


def section(version):
    """The text under the version's heading, or None where there is no such heading."""
    heading = rf"^## \[{re.escape(version)}\] - \d{{4}}-\d\d-\d\d$"
    found = re.search(heading + r"(.*?)(?=^## |\Z)", CHANGELOG.read_text("utf-8"), re.M | re.S)
    return found and found[1].strip()


def fold(version, date):
    if not re.fullmatch(r"\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?", version):
        sys.exit(f"changelog: {version} is not a version")
    datetime.date.fromisoformat(date)
    if section(version) is not None:
        sys.exit(f"changelog: CHANGELOG.md has a section for {version} already")
    files = sorted(f for f in (ROOT / "changelog.d").glob("*.md") if f.name != "README.md")
    if not files:
        sys.exit("changelog: changelog.d/ holds no note")
    notes = [f.read_text("utf-8").strip() for f in files]
    for file, note in zip(files, notes):
        if not note or re.search(r"^##? ", note, re.M):
            sys.exit(f"changelog: {file.name} is empty, or holds a heading of the changelog's own")
    text = CHANGELOG.read_text("utf-8")
    if not text.startswith(TITLE):
        sys.exit("changelog: CHANGELOG.md does not begin with its title")
    added = f"## [{version}] - {date}\n\n" + "\n".join(notes) + "\n\n"
    CHANGELOG.write_text(TITLE + added + text[len(TITLE):], "utf-8")
    for file in files:
        file.unlink()
    print(added, end="")


command, version, date = (sys.argv[1:] + [None] * 3)[:3]
if command == "fold" and version and len(sys.argv) <= 4:
    fold(version, date or datetime.datetime.now(datetime.timezone.utc).date().isoformat())
elif command == "section" and version and len(sys.argv) == 3:
    text = section(version)
    if not text:
        sys.exit(f"changelog: CHANGELOG.md has no section for {version}, or an empty one")
    print(text)
else:
    sys.exit(__doc__)
