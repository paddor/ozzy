# Releasing

How Ozzy crates reach crates.io. For maintainers.

## How it works

- After a green CI run on a push to `main`, the `Release-plz` workflow
  (`release-plz.yml`) publishes merged version bumps and opens or updates a
  release PR.
- Only the tested, latest `main` revision publishes. Failed or superseded
  revisions do not.
- Bot-created release PRs dispatch the same required CI checks.
- Publishing uses crates.io trusted publishing over OIDC. No long-lived
  registry secret exists.
- Each published crate gets a `<crate>-v<version>` tag and a GitHub release
  that links to [CHANGELOG.md](CHANGELOG.md).
- Release-plz does not edit `CHANGELOG.md`.

## Release steps

1. Review the release PR's proposed versions and dependency updates.
2. In [CHANGELOG.md](CHANGELOG.md), add `## [<version>] - <YYYY-MM-DD>`
   directly below `## [Unreleased]`, with categorized subsections. Never edit
   existing version sections.
3. Write the release's [samples](ozzy-sim/samples/README.md): stores that later
   releases open, and the messages it writes. A test fails until they are there.
   If the [protocol version](doc/PROTOCOL.md#versions) changed, say so under
   Breaking, and add a row to the table there.
4. Merge with all required checks green.
5. Check the `Release-plz` run and the crates.io pages.
6. To retry a failed release, dispatch `Release-plz` manually on `main` after
   a green CI run. Release-plz publishes only while the head of `main` is a
   merge from a `release-plz-` branch, so merge a fix from such a branch; the
   merge publishes every crate not yet on crates.io.

## Published crates

- [release-plz.toml](release-plz.toml) lists the crates that release
  (`release = true`).
- `ozzy-bench`, `ozzy-sim`, `ozzy-test-alloc`, `ozzy-python`, `ozzy-java`, and
  `ozzy-bindings` are
  `publish = false`.
- CI's `publish-check` job dry-runs `cargo publish` for every other workspace
  crate.
- Release-plz orders publishes by normal dependencies only. A dev-dependency
  on a workspace crate that is not also an upstream normal dependency is
  path-only, without a version, so `cargo publish` strips it; a versioned one
  can name a version not published yet and stop the release.

## Python package

`bindings/python` builds the `ozzy` Python package with maturin. Its version
comes from the Rust workspace. Refresh `bindings/python/uv.lock` after a version
bump and run `scripts/check-python.sh` for Python 3.12 and 3.14 before preparing
wheels. Build commands and supported APIs live in the
[Python SDK README](bindings/python/README.md); raise the tag in its install
command once the crates are out. Python packages are not uploaded by the crates.io
release workflow.

## Java package

`bindings/java/pom.xml` versions `io.github.paddor:ozzy-java`; keep it and
the dependency snippet in the [Java SDK README](bindings/java/README.md)
aligned with the Rust workspace. `scripts/check-java.sh` builds a Java-only
JAR, a current-platform classifier JAR containing the native library, and
the sources and Javadoc JARs. Test Java 22 and a newer JDK before preparing
packages.

- No release uploads it by itself: Maven Central limits how much is uploaded per
  month. Once the crates are out, run
  `gh workflow run release-java.yml --ref ozzy-v<version>`, and check Maven Central.
- That job builds the release native library, runs `scripts/check-java.sh`,
  and uploads signed JARs to Maven Central with `scripts/publish-java.sh`.
- The upload fails when the pom version differs from the workspace version.
  Central versions are immutable.
- To retry, run it again on the tag.
- Repository secrets: `CENTRAL_USERNAME` and `CENTRAL_PASSWORD` (a Central
  Portal user token for the `io.github.paddor` namespace),
  `MAVEN_GPG_PRIVATE_KEY` (armored secret key), and `MAVEN_GPG_PASSPHRASE`.

## Trusted publisher setup

A new crate's first version is published by hand: an owner runs
`cargo publish -p <crate>`, after any unpublished workspace crate it depends
on. Trusted publishing covers later versions.

For each released crate, open `https://crates.io/crates/<crate>/settings` and
add a GitHub trusted publisher:

| Field | Value |
| --- | --- |
| Owner | `paddor` |
| Repository | `ozzy` |
| Workflow | `release-plz.yml` |
| Environment | None |

This needs a crate owner's account or a token with the trusted-publishing
scope.

Correctness checks and soaks: [DEVELOPMENT.md](DEVELOPMENT.md). Performance
isolation: [BENCHMARKS.md](BENCHMARKS.md).
