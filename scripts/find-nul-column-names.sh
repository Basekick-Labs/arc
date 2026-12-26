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

dbs=$(arc "$ARC/api/v1/databases") || { printf 'ERROR\t-\t-\t%s\n' "listing databases failed"; exit 1; }
names=$(printf '%s' "$dbs" | jq -er '.databases | map(.name)[]') || {
	printf 'ERROR\t-\t-\t%s\n' "$dbs"
	exit 1
}

for db in $names; do
	db_uri=$(jq -rn --arg s "$db" '$s | @uri')
	ms=$(arc "$ARC/api/v1/databases/$db_uri/measurements") || { printf 'ERROR\t%s\t-\t%s\n' "$db" "listing measurements failed"; failed=1; continue; }
	if ! printf '%s' "$ms" | jq -e '.measurements | type == "array"' >/dev/null 2>&1; then
		printf 'ERROR\t%s\t-\t%s\n' "$db" "$ms"
		failed=1
		continue
	fi
	mnames=$(printf '%s' "$ms" | jq -r '.measurements[].name')
	for m in $mnames; do
		body=$(jq -n --arg m "$m" '{sql: ("SELECT column_name FROM (DESCRIBE SELECT * FROM \"" + ($m | gsub("\""; "\"\"")) + "\") WHERE contains(column_name, chr(0))")}')
		out=$(arc -X POST "$ARC/api/v1/query" -H "x-arc-database: $db" -H 'Content-Type: application/json' -d "$body") || {
			printf 'ERROR\t%s\t%s\t%s\n' "$db" "$m" "query request failed"
			failed=1
			continue
		}
		if ! printf '%s' "$out" | jq -e '.success == true' >/dev/null 2>&1; then
			printf 'ERROR\t%s\t%s\t%s\n' "$db" "$m" "$out"
			failed=1
			continue
		fi
		printf '%s' "$out" | jq -r --arg db "$db" --arg m "$m" '.data[] | "\($db)\t\($m)\t\(.[0] | tojson)"'
	done
done
exit $failed
