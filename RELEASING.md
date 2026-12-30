# Releasing

1. **Fold the notes** on a branch: `tools/changelog.py fold <version>` turns the files of
   [changelog.d](changelog.d/README.md) into the version's section of `CHANGELOG.md`. Read it as a
   caller would, and edit it where it needs a sentence above its items.
2. **Move the version** in `Cargo.toml` and `Cargo.lock` to the same one, and open the pull request.
3. **Read the package before the tag.** On the commit to be tagged, from a clean checkout:

   ```sh
   tools/gate.sh package
   ```

   It prints the version's section of the changelog, the result of the publish dry run and the size
   of the `.crate` file in bytes, and fails where the section is absent or empty. It is also a check
   of every pull request that changes more than documents.
4. **Ask the advisories before the tag**: `tools/gate.sh advisories` checks the lock against those
   published today. No pull request runs it; the release does, and does not publish where it fails.
5. **Tag** that commit of `main`, `v<version>`.
   [release.yml](.github/workflows/release.yml) checks the tag against `Cargo.toml`, the section and
   `main`, runs the gate on the tag and the advisories check, then publishes.
