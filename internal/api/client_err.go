package api

import (
	"strings"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/rs/zerolog"
)

// clientErrText is the text of an error from DuckDB execution (or from
// reading storage) as a client may see it: the message and its hint lines,
// without DuckDB's statement context (Arc's rewritten SQL) and without
// storage paths (sqlutil.ClientErrText). The paths it removed are logged in
// their own field: the log sanitiser drops them from the error too, and
// support needs to know which file an error was about. Use it only for the
// response text; classify on the original error.
func clientErrText(logger zerolog.Logger, err error) string {
	text, paths := sqlutil.ClientErrText(err.Error())
	if len(paths) > 0 {
		logger.Warn().Strs("paths", paths).Msg("error named storage paths; removed from the response")
	}
	// Appended after ClientErrText, whose line and length caps would
	// otherwise drop it (#2079).
	if objectStoreDenied(err) {
		text += "\n" + objectStoreDeniedHint
	}
	return text
}

// objectStoreDeniedHint is what a query refused by the object store (HTTP
// 403) is told to check (#2079). DuckDB's 403 says nothing more, and the
// startup write check proves only that Arc's own client can read; DuckDB
// reads with its own secret.
const objectStoreDeniedHint = "HINT: the object store refused access (HTTP 403). Check the credentials Arc uses, the bucket policy and, if the bucket uses SSE-KMS, kms:Decrypt on its key."

// objectStoreDenied reports a DuckDB HTTP error whose status is 403, by the
// error's type and its anchored prefix, as vanishedFile does for 404.
func objectStoreDenied(err error) bool {
	msg, ok := duckdbMessage(err, duckdb.ErrorTypeHTTP)
	if !ok || !strings.HasPrefix(msg, "HTTP Error: HTTP ") {
		return false
	}
	return strings.Contains(msg, "(HTTP 403")
}
