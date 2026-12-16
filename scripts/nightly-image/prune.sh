#!/usr/bin/env bash
# Prune nightly images (#2087) to the nightlies still published.
#
# usage: prune.sh OWNER PACKAGE "KEEP_TAG..."   (DRY_RUN=1 deletes nothing)
#
# A package version is pruned only when it HAS tags, every tag is a nightly
# tag (nightly-YYYYMMDD or nightly-YYYYMMDD.N), and none of them is kept. Its
# platform manifests (untagged versions) go with it, unless a kept nightly
# also points at one. Nothing else is touched: release images, their
# untagged platform manifests and their .sig tags never match.
#
# The index is deleted before its platform manifests, so a failure part-way
# leaves unreferenced manifests, never an index that points at a deleted one.
#
# Never fails the run: the nightly is already published when this runs. Every
# problem is a warning and a line in the step summary. Deleting needs the
# Admin role on the package for this repository.
set -uo pipefail

owner=$1 pkg=$2 keep=$3
image="ghcr.io/$(tr '[:upper:]' '[:lower:]' <<<"$owner")/$pkg"
keep_json=$(tr ' ' '\n' <<<"$keep" | grep -v '^$' | jq -R . | jq -cs .)
summary=${GITHUB_STEP_SUMMARY:-/dev/null}

warn() { echo "::warning::$1"; echo "- $1" >> "$summary"; }
delete() { # delete ID WHAT
  if [ "${DRY_RUN:-0}" = 1 ]; then echo "would delete $2"; return 0; fi
  if gh api --method DELETE "orgs/$owner/packages/container/$pkg/versions/$1" > /dev/null; then
    echo "deleted $2"
  else
    warn "could not delete $2 (version $1); deleting needs the Admin role on the $pkg package for this repository"
    return 1
  fi
}
children() { docker buildx imagetools inspect --raw "$image@$1" | jq -er '.manifests[].digest'; }

if [ "$(jq length <<<"$keep_json")" = 0 ]; then
  warn "no kept nightly tags were given; nothing pruned"
  exit 0
fi
if ! versions=$(gh api --method GET --paginate --slurp "orgs/$owner/packages/container/$pkg/versions" -F per_page=100); then
  warn "could not list the $pkg package versions; nothing pruned"
  exit 0
fi
versions=$(jq -c 'add' <<<"$versions")

re='^nightly-[0-9]{8}([.][0-9]+)?$'
candidates=$(jq -c --argjson keep "$keep_json" --arg re "$re" '
  .[] | .metadata.container.tags as $t
  | select(($t | length) > 0 and all($t[]; test($re)) and (any($t[]; IN($keep[])) | not))
  | {id, name, tags: ($t | join(","))}' <<<"$versions")
if [ -z "$candidates" ]; then
  echo "No nightly images to prune."
  exit 0
fi

# Platform manifests a kept nightly points at. If any kept index cannot be
# read, no platform manifest is deleted this run.
children_ok=1
kept_children=""
for digest in $(jq -r --argjson keep "$keep_json" '.[] | select(any(.metadata.container.tags[]; IN($keep[]))) | .name' <<<"$versions"); do
  if ! c=$(children "$digest"); then
    warn "could not read kept image $digest; no platform manifest is deleted this run"
    children_ok=0
    break
  fi
  kept_children+=$c$'\n'
done

deleted=""
while read -r v; do
  id=$(jq -r .id <<<"$v") name=$(jq -r .name <<<"$v") tags=$(jq -r .tags <<<"$v")
  mine=""
  if [ "$children_ok" = 1 ] && ! mine=$(children "$name"); then
    warn "could not read $tags ($name); its platform manifests are left"
    mine=""
  fi
  delete "$id" "$tags ($name)" || continue
  for c in $mine; do
    grep -qxF "$c" <<<"$kept_children" && continue
    grep -qxF "$c" <<<"$deleted" && continue
    cid=$(jq -r --arg d "$c" '.[] | select(.name == $d and (.metadata.container.tags | length) == 0) | .id' <<<"$versions")
    [ -n "$cid" ] || continue
    delete "$cid" "platform manifest $c of $tags" && deleted+=$c$'\n'
  done
done <<<"$candidates"
