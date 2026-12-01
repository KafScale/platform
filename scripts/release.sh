#!/usr/bin/env bash
# Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
# This project is supported and financed by Scalytics, Inc. (www.scalytics.io).
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
set -euo pipefail
shopt -s nullglob

usage() {
  cat <<'EOF'
Usage: scripts/release.sh -tag vX.Y.Z

Prepares a release branch, bumps versions, generates release notes from git
history, commits, and pushes the branch.

The KafScale chart version becomes X.Y.Z and must be newer than the current
one. Each processor chart gets a patch bump from its current version. Every
chart appVersion becomes vX.Y.Z.
EOF
}

tag=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    -tag)
      tag="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage
      exit 1
      ;;
  esac
done

if [[ -z "$tag" ]]; then
  echo "Missing -tag vX.Y.Z" >&2
  usage
  exit 1
fi

if [[ ! "$tag" =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
  echo "Tag must match vX.Y.Z, got: $tag" >&2
  exit 1
fi

chart_version="${tag#v}"
main_chart="deploy/helm/kafscale/Chart.yaml"
addon_charts=(addons/processors/*/deploy/helm/*/Chart.yaml)
modfiles=(addons/processors/*/go.mod)
branch="prep-${tag}"
release_file="docs/releases/${tag}.md"

chart_field() {
  sed -n -E "s/^$2: \"?([^\"]*)\"?$/\1/p" "$1"
}

rewrite() {
  local file="$1" expression="$2" updated
  updated="$(sed -E "$expression" "$file")"
  printf '%s\n' "$updated" > "$file"
}

if [[ ${#addon_charts[@]} -eq 0 ]]; then
  echo "No processor charts found under addons/processors." >&2
  exit 1
fi

if [[ ${#modfiles[@]} -eq 0 ]]; then
  echo "No processor go.mod files found under addons/processors." >&2
  exit 1
fi

current_chart_version="$(chart_field "$main_chart" version)"
if [[ ! "$current_chart_version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "Chart version in $main_chart must match X.Y.Z, got: $current_chart_version" >&2
  exit 1
fi

if [[ "$current_chart_version" == "$chart_version" || "$(printf '%s\n%s\n' "$current_chart_version" "$chart_version" | sort -V | tail -n 1)" != "$chart_version" ]]; then
  echo "Chart version $chart_version must be newer than the current $current_chart_version in $main_chart." >&2
  exit 1
fi

addon_chart_versions=()
for chart in "${addon_charts[@]}"; do
  current="$(chart_field "$chart" version)"
  if [[ ! "$current" =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]]; then
    echo "Chart version in $chart must match X.Y.Z, got: $current" >&2
    exit 1
  fi
  addon_chart_versions+=("${BASH_REMATCH[1]}.${BASH_REMATCH[2]}.$((BASH_REMATCH[3] + 1))")
done

if [[ -e "$release_file" ]]; then
  echo "Release notes already exist: $release_file" >&2
  exit 1
fi

if [[ -n "$(git status --porcelain)" ]]; then
  echo "Working tree is dirty; commit or stash changes before running." >&2
  exit 1
fi

git checkout -b "$branch"

rewrite "$main_chart" "s/^version: .*/version: ${chart_version}/; s/^appVersion: .*/appVersion: \"${tag}\"/"

for i in "${!addon_charts[@]}"; do
  rewrite "${addon_charts[$i]}" "s/^version: .*/version: ${addon_chart_versions[$i]}/; s/^appVersion: .*/appVersion: \"${tag}\"/"
done

for modfile in "${modfiles[@]}"; do
  rewrite "$modfile" "s|(github.com/KafScale/platform/v2) v[0-9]+\.[0-9]+\.[0-9]+|\\1 ${tag}|g"
done

prev_tag="$(git tag -l 'v*' | sort -V | tail -n 1)"
log_range="HEAD"
if [[ -n "$prev_tag" ]]; then
  log_range="${prev_tag}..HEAD"
fi

release_date="$(date +%F)"
commit_notes="$(git log --pretty=format:'- %s (%h)' ${log_range})"

cat > "$release_file" <<EOF
<!--
Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
This project is supported and financed by Scalytics, Inc. (www.scalytics.io).

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# ${tag}

Release date: ${release_date}

## Highlights

- TODO: Add high-level highlights for this release.

## Changes

${commit_notes}

## Bug fixes

- TODO: Summarize user-facing fixes.

## Maintenance

- TODO: Summarize dependency/tooling updates.

## Security fixes

- No known runtime vulnerabilities were fixed in this release.
EOF

git add "$main_chart" "${addon_charts[@]}" "${modfiles[@]}" "$release_file"

git commit -m "release: prep ${tag}"
git push -u origin "$branch"
