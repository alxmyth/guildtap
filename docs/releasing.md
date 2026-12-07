# Releasing Guildtap

A release is an annotated version tag on `main`. Pushing the tag starts the
[release workflow](../.github/workflows/release.yml), which publishes the
GitHub release and the Go module version. Nothing else needs to be built or
uploaded: users install with `go install` or `go get`.

## Versions

Versions follow [Semantic Versioning](https://semver.org/) as `vMAJOR.MINOR.PATCH`.
While the major version is 0:

- **Patch** (`v0.1.1`) for fixes and documentation.
- **Minor** (`v0.2.0`) for new features, and for a breaking change if one is
  ever unavoidable. List a breaking change under **Changed** or **Removed** in
  the changelog and say what users must do.

The event schema and the public `event` and `client` packages change only
additively (see [contributing](../CONTRIBUTING.md)). Reaching v1 would promise
that for the whole public API; a later v2 would need a `/v2` module path.

A pre-release such as `v0.2.0-rc.1` is published as a GitHub pre-release, and
`go get @latest` skips it.

## Steps

1. Make sure CI passed on the `main` commit you are releasing.
2. In `CHANGELOG.md`, rename **Unreleased** to the new version with today's
   date, start a new empty **Unreleased** section, and update the comparison
   links at the bottom. Commit that on `main`, push it, and wait for CI to pass
   on that commit too.

   A pre-release gets its own section, such as `## [0.2.0-rc.1]`. For the final
   release, merge the pre-release sections into one `## [0.2.0]` section.
3. Check the version once more, since a pushed tag cannot be taken back. This
   must print the changelog heading:

   ```sh
   git fetch origin && git grep -F '## [0.2.0]' origin/main -- CHANGELOG.md
   ```

4. Tag that commit and push the tag:

   ```sh
   git tag -a v0.2.0 -m "Guildtap v0.2.0"
   git push origin v0.2.0
   ```

5. Watch the release workflow. It:
   1. checks that the tag is a semantic version, annotated, on `main`, and has
      a section in `CHANGELOG.md`;
   2. runs the full CI checks on the tagged commit, including the
      vulnerability check, so a newly published advisory also stops a release;
   3. creates the GitHub release with that changelog section as its notes;
   4. asks the Go module mirror for the version, which also lists it on
      [pkg.go.dev](https://pkg.go.dev/github.com/alxmyth/guildtap).

## A release is permanent

Once the Go module mirror has fetched a version, it keeps that version's
contents for good, even if the tag moves or the repository disappears. The
repository's rules therefore stop version tags from being moved or deleted, and
GitHub keeps releases immutable.

So never fix a release in place. If one is broken, publish the fix as the next
patch version. If nobody should use it at all, also add a `retract` directive to
`go.mod` in that fix, with a comment saying why:

```
retract v0.2.0 // Breaks resume after reconnect; use v0.2.1.
```

If the release workflow fails for a reason outside the code, such as a runner
outage, re-run it from the Actions page. Any other failure uses up the version:
a tag that is not annotated, a missing changelog section, failing checks or a
new vulnerability advisory. Re-running reads the same tagged commit, and the
tag can no longer be deleted, though `go get` can still fetch it. Fix the cause
on `main`, then release the next patch version.
