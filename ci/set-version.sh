#!/usr/bin/env bash
# Sets the version of kinetio and kinetio-macros, the kinetio-macros
# dependency requirement, and the matching Cargo.lock entries.
#
#   ci/set-version.sh 0.3.0      (a leading "v" is stripped: v0.3.0 works too)
#
# The release workflow runs it with the release tag, so Cargo.toml never
# has to be bumped by hand before tagging.
set -euo pipefail

version="${1:?usage: ci/set-version.sh <version>}"
version="${version#v}"

# Major.minor.patch, with an optional -pre and +build suffix (SemVer 2.0).
semver='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$'
if ! [[ "$version" =~ $semver ]]; then
  echo "::error::'$version' is not a SemVer version (expected e.g. v0.3.0)" >&2
  exit 1
fi

cd "$(dirname "$0")/.."

# The first `version = "..."` line of each manifest is its [package] version.
for manifest in Cargo.toml macros/Cargo.toml; do
  sed -i "0,/^version = \".*\"/s//version = \"$version\"/" "$manifest"
done

# kinetio's requirement on kinetio-macros must match what is published.
sed -i -E "s/^(kinetio-macros = \{ version = )\"[^\"]*\"/\1\"$version\"/" Cargo.toml

# The lock file entries of the two workspace crates.
for crate in kinetio kinetio-macros; do
  sed -i "/^name = \"$crate\"$/{n;s/^version = \".*\"/version = \"$version\"/}" Cargo.lock
done

# Fail here, not halfway through publishing, if anything was missed.
for manifest in Cargo.toml macros/Cargo.toml; do
  got=$(sed -n 's/^version = "\(.*\)"/\1/p' "$manifest" | head -1)
  [ "$got" = "$version" ] || { echo "::error::$manifest still says $got" >&2; exit 1; }
done
grep -q "^kinetio-macros = { version = \"$version\"" Cargo.toml \
  || { echo "::error::kinetio-macros requirement in Cargo.toml was not updated" >&2; exit 1; }
cargo metadata --format-version 1 --locked >/dev/null

echo "Set kinetio and kinetio-macros to $version"
