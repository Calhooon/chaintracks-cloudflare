# Unreleased notes

A pull request that changes what the service or the crate does adds one file here, and leaves
`CHANGELOG.md` alone; so two pull requests in flight never edit the same lines.

- **Its name** is the issue's or the pull request's number, or a few words: `70.md`, `tip-age.md`.
- **Its text** is one or more Markdown list items, as they are to stand in the changelog: what the
  version does and what a caller meets. No `#` or `##` heading.

```md
- **`/getInfo` gains `servedHeight`**: the height of the tip the routes serve.
```

A release folds the notes, in the order of their names, into one section of `CHANGELOG.md` headed by
the version and the date, and removes their files: `tools/changelog.py fold <version>`.

The fold refuses, by name, a note that holds only comments, headings or blanks, and anything here but
this page that is not a file whose name ends in `.md`; then it changes no file.
