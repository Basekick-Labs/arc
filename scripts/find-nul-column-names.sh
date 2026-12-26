#!/bin/sh
# find-nul-column-names.sh: list tag and field names holding a NUL byte (U+0000).
#
# Arc refuses such names at ingest from v2027.01.1; data written before can
# still hold them. Query results cut such a name at the NUL ("time\0x" reads
# back as a second "time"), and SQL cannot name the column.
#
# Usage:
#   ARC=http://localhost:8000 TOKEN=<admin token> scripts/find-nul-column-names.sh
#
# Output, tab-separated, one line per finding:
#   <database> <measurement> <name as JSON, NUL shown as \u0000>
#   ERROR <database> <measurement or -> <the response>   (never read as "clean")
# Exit status: 0 if every measurement was checked, 1 if any check failed.
#
# Use an admin token when auth is on. The listings and queries answer only
# for what the token may read, so a narrower token checks less, silently.
#
# Cost: one query per measurement, each reading every Parquet footer Arc's
# query of that measurement reads. On S3, Azure or GCS that is a LIST plus
# one footer GET per file. It runs on the node it is pointed at.
#
# It lists through /api/v1/databases and /api/v1/databases/{db}/measurements,
# which read the storage backend (object storage too), and asks DESCRIBE,
# which sees names held only by data files. Needs curl and jq.

ARC=${ARC:-http://localhost:8000}
failed=0

arc() { # arc <curl args...>: the body; non-zero when the request failed
	if [ -n "$TOKEN" ]; then
		curl -sS -H "Authorization: Bearer $TOKEN" "$@"
	else
		curl -sS "$@"
	fi
}

error() { # error <database> <measurement> <detail>
	printf 'ERROR\t%s\t%s\t%s\n' "$1" "$2" "$3"
	failed=1
}

dbs=$(arc "$ARC/api/v1/databases") || { error - - "listing databases failed"; exit 1; }
if ! printf '%s' "$dbs" | jq -e '.databases | type == "array"' >/dev/null 2>&1; then
	error - - "$dbs"
	exit 1
fi
if printf '%s' "$dbs" | jq -e '.databases | length == 0' >/dev/null; then
	echo "find-nul-column-names: no databases" >&2
	exit 0
fi

# Names are read one per line, never word-split or glob-expanded: a
# measurement directory may be called "*" or "a b".
while IFS= read -r db; do
	[ -n "$db" ] || continue
	db_uri=$(jq -rn --arg s "$db" '$s | @uri')
	ms=$(arc "$ARC/api/v1/databases/$db_uri/measurements") || { error "$db" - "listing measurements failed"; continue; }
	if ! printf '%s' "$ms" | jq -e '.measurements | type == "array"' >/dev/null 2>&1; then
		error "$db" - "$ms"
		continue
	fi
	mnames=$(printf '%s' "$ms" | jq -r '.measurements[].name') || { error "$db" - "$ms"; continue; }
	while IFS= read -r m; do
		[ -n "$m" ] || continue
		body=$(jq -n --arg m "$m" '{sql: ("SELECT column_name FROM (DESCRIBE SELECT * FROM \"" + ($m | gsub("\""; "\"\"")) + "\") WHERE contains(column_name, chr(0))")}')
		out=$(arc -X POST "$ARC/api/v1/query" -H "x-arc-database: $db" -H 'Content-Type: application/json' -d "$body") || {
			error "$db" "$m" "query request failed"
			continue
		}
		# A measurement with no files answers success with no columns:
		# nothing was checked, so it is not clean.
		if ! printf '%s' "$out" | jq -e '.success == true and .columns == ["column_name"]' >/dev/null 2>&1; then
			error "$db" "$m" "$out"
			continue
		fi
		found=$(printf '%s' "$out" | jq -r --arg db "$db" --arg m "$m" '.data[] | "\($db)\t\($m)\t\(.[0] | tojson)"') || {
			error "$db" "$m" "$out"
			continue
		}
		[ -z "$found" ] || printf '%s\n' "$found"
	done <<EOF
$mnames
EOF
done <<EOF
$(printf '%s' "$dbs" | jq -r '.databases[].name')
EOF
exit $failed
