#!/usr/bin/env python3
"""The changelog's two commands (changelog.d/README.md says what a note is).

  tools/changelog.py fold <version> [<date>]   the notes of changelog.d/ become the version's section
                                               at the top of CHANGELOG.md, and their files are removed
  tools/changelog.py section <version>         prints the version's section; fails where CHANGELOG.md
                                               has none, or one that says nothing

The date is YYYY-MM-DD; without one it is today's, in UTC. A fold that is refused has changed no file.
"""
import datetime
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
CHANGELOG = ROOT / "CHANGELOG.md"
TITLE = "# Changelog\n\n"
NUMBER = r"(0|[1-9][0-9]*)"
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?"
DATE = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"


def section(text, version):
    """The text under the version's heading, or None where there is no such heading."""
    heading = rf"^## \[{re.escape(version)}\] - {DATE}$"
    found = re.search(heading + r"(.*?)(?=^## |\Z)", text, re.M | re.S)
    return found and found[1].strip()


def says_something(text):
    """Whether a line is left once comments, headings and blanks are taken away."""
    text = re.sub(r"<!--.*?(-->|\Z)", "", text, flags=re.S)
    return any(line.strip() and not re.match(r" {0,3}#+(\s|$)", line) for line in text.splitlines())


def is_date(date):
    try:
        return bool(re.fullmatch(DATE, date) and datetime.date.fromisoformat(date))
    except ValueError:
        return False


def fold(version, date):
    if not re.fullmatch(VERSION, version):
        sys.exit(f"changelog: {version} is not a version")
    if not is_date(date):
        sys.exit(f"changelog: {date} is not a date in the form YYYY-MM-DD")
    text = CHANGELOG.read_text("utf-8")
    if not text.startswith(TITLE):
        sys.exit("changelog: CHANGELOG.md does not begin with its title")
    if section(text, version) is not None:
        sys.exit(f"changelog: CHANGELOG.md has a section for {version} already")
    files = sorted(f for f in (ROOT / "changelog.d").iterdir() if f.name != "README.md")
    if not files:
        sys.exit("changelog: changelog.d/ holds no note")
    for file in files:
        if file.suffix != ".md" or file.is_symlink() or not file.is_file():
            sys.exit(f"changelog: changelog.d/{file.name} is not a note: a note is a file whose name ends in .md")
    notes = [f.read_text("utf-8").strip() for f in files]
    for file, note in zip(files, notes):
        if not says_something(note) or re.search(r"^##? ", note, re.M):
            sys.exit(f"changelog: {file.name} is empty, or holds a heading of the changelog's own")
    body = "\n".join(notes)
    added = f"## [{version}] - {date}\n\n{body}\n\n"
    text = TITLE + added + text[len(TITLE):]
    if section(text, version) != body:
        sys.exit(f"changelog: the section of {version} would not read back as its notes")
    CHANGELOG.write_text(text, "utf-8")
    for file in files:
        file.unlink()
    print(added, end="")


command, version, date = (sys.argv[1:] + [None] * 3)[:3]
if command == "fold" and version and len(sys.argv) <= 4:
    fold(version, datetime.datetime.now(datetime.timezone.utc).date().isoformat() if date is None else date)
elif command == "section" and version and len(sys.argv) == 3:
    text = section(CHANGELOG.read_text("utf-8"), version)
    if not text or not says_something(text):
        sys.exit(f"changelog: CHANGELOG.md has no section for {version}, or an empty one")
    print(text)
else:
    sys.exit(__doc__)
