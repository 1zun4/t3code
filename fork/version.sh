#!/usr/bin/env bash
set -euo pipefail

base=$(git describe --tags --abbrev=0 --match 'v[0-9]*' --exclude '*-*')
IFS=. read -r major minor patch <<<"${base#v}"
last=$(git ls-remote --tags origin "v$major.$minor.*" |
  sed -n "s#.*refs/tags/v$major\.$minor\.\([0-9]\{3,\}\)\$#\1#p" | sort -n | tail -1)
floor=$((patch > 0 ? patch * 100 : 100))
[ "${last:-0}" -gt "$floor" ] || last=$floor
echo "$major.$minor.$((last + 1))"
