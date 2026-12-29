#!/usr/bin/env bash
# publish one crate to crates.io, for the publish steps of release.yml.
#
#   scripts/publish.sh <crate>
#
# a crate whose version is already out is passed over, so a publish job that
# stopped halfway can be re-run. cargo and crates.io word that answer
# differently; any other failure stays one.
set -euo pipefail

crate="${1:?usage: scripts/publish.sh <crate>}"

out=$(cargo publish -p "$crate" --no-verify 2>&1) && rc=0 || rc=$?
echo "$out"
[ "$rc" -eq 0 ] || grep -qE "already uploaded|already exists on crates\.io" <<<"$out"
