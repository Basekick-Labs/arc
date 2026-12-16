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
# Three passes: read every candidate's platform manifests, delete the
# indexes, then delete the platform manifests no remaining index points at
# (a kept nightly, or a candidate whose delete failed). So a failure part-way
# never leaves an index pointing at a deleted manifest. What it can leave is
# untagged platform manifests: nothing finds those again once their index is
# gone, so each such case is a warning.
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
delete() { # delete ID WHAT [WHAT_IF_LEFT]
  if [ "${DRY_RUN:-0}" = 1 ]; then echo "would delete $2"; return 0; fi
  if gh api --method DELETE "orgs/$owner/packages/container/$pkg/versions/$1" > /dev/null; then
    echo "deleted $2"
  else
    warn "could not delete $2 (version $1)${3:+; $3}; deleting needs the Admin role on the $pkg package for this repository"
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

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# Pass 1: every candidate's platform manifests, before anything is deleted.
i=0
while read -r v; do
  i=$((i + 1))
  echo "$v" > "$tmp/$i.json"
  : > "$tmp/$i.children"
  [ "$children_ok" = 1 ] || continue
  name=$(jq -r .name <<<"$v")
  if ! children "$name" > "$tmp/$i.children" < /dev/null; then
    warn "could not read $(jq -r .tags <<<"$v") ($name); its platform manifests are left behind"
    : > "$tmp/$i.children"
    touch "$tmp/$i.unread"
  fi
done <<<"$candidates"

# Pass 2: the indexes. One that stays still points at its manifests.
: > "$tmp/referenced"
printf '%s' "$kept_children" >> "$tmp/referenced"
: > "$tmp/gone"
pruned=0
for f in "$tmp"/*.json; do
  b=${f%.json}
  id=$(jq -r .id "$f") name=$(jq -r .name "$f") tags=$(jq -r .tags "$f")
  if delete "$id" "$tags ($name)" < /dev/null; then
    pruned=$((pruned + 1))
    cat "$b.children" >> "$tmp/gone"
  else
    cat "$b.children" >> "$tmp/referenced"
    # Its manifests are unknown, so any of them may be shared: delete none.
    [ -e "$b.unread" ] && children_ok=0
  fi
done
if [ "$children_ok" != 1 ]; then
  [ "$pruned" -gt 0 ] && warn "the platform manifests of $pruned pruned nightly images are left behind; nothing will find them again"
  exit 0
fi

# Pass 3: the platform manifests of deleted indexes that nothing else uses.
sort -u "$tmp/gone" | while read -r c; do
  [ -n "$c" ] || continue
  grep -qxF "$c" "$tmp/referenced" && continue
  cid=$(jq -r --arg d "$c" '.[] | select(.name == $d and (.metadata.container.tags | length) == 0) | .id' <<<"$versions")
  [ -n "$cid" ] || continue
  delete "$cid" "platform manifest $c" "nothing will find it again" < /dev/null || true
done
