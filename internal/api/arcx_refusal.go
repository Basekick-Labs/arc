package api

// No build tag, and no import of internal/arcxrouter or internal/arcxengine's
// cgo half: like arcx_vanished.go, the stock binary compiles and tests this.

import (
	"context"
	"errors"
	"time"

	sqlutil "github.com/basekick-labs/arc/internal/sql"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// arcxRefusalError is the arcx engine refusing a file it proved bad, or one over a
// decode limit (cf-1). arcxengine.ErrCorrupt implements it. client is the one line a
// client may see (fixed engine wording, no path); detail names the file and is for
// the log only. Error() carries the detail after a newline, so a response must be
// built from client, never from Error() (ClientErrText keeps five lines).
type arcxRefusalError interface {
	error
	ArcxRefusal() (kind, client, detail string)
}

// arcxRefusalOf finds a refusal through any %w wrapping (drainArrowBatches and the
// stream writers wrap the reader's error).
func arcxRefusalOf(err error) (arcxRefusalError, bool) {
	var r arcxRefusalError
	if errors.As(err, &r) {
		return r, true
	}
	return nil, false
}

// arcxRefusalClientText is the refusal's client line through the response
// sanitiser, as every query error is: it removes any storage path (the engine's
// line has none; this is the boundary that would catch a regression).
func arcxRefusalClientText(logger zerolog.Logger, r arcxRefusalError) string {
	_, client, _ := r.ArcxRefusal()
	text, paths := sqlutil.ClientErrText(client)
	if len(paths) > 0 {
		logger.Warn().Strs("paths", paths).Msg("arcx refusal named storage paths; removed from the response")
	}
	return text
}

// arcxRefusalStatus is the HTTP status of a refused file: 500, what Arc answers when
// DuckDB itself fails on a stored file (database.storedFileFault leaves it
// unclassified). Not 503: a retry reads the same bytes. Not 400: the query is fine.
const arcxRefusalStatus = fiber.StatusInternalServerError

// respondArcxRefusal answers a JSON or msgpack query whose engine refused a file
// before any byte was written (at the entry, or on the stream's first batch). The
// router has already logged the refusal with its detail and counted it. This owns
// cancel (the caller treats the query as handled), records the failure and gives
// the registry its disposition; DuckDB is never run.
func (h *QueryHandler) respondArcxRefusal(c *fiber.Ctx, cancel context.CancelFunc, refusal arcxRefusalError, start time.Time, onFail func(string)) {
	if cancel != nil {
		cancel()
	}
	metrics.Get().RecordQueryFailure(metrics.QueryEngineArcx, time.Since(start).Microseconds())
	text := arcxRefusalClientText(h.logger, refusal)
	if onFail != nil {
		onFail(text)
	}
	_ = respondError(c, arcxRefusalStatus, text, time.Now().UTC().Format(time.RFC3339), start)
}

// respondArcxArrowRefusal is respondArcxRefusal for /api/v1/query/arrow, whose
// errors before a body are JSON (the endpoint's DuckDB failure shape).
func (h *QueryHandler) respondArcxArrowRefusal(c *fiber.Ctx, cancel context.CancelFunc, refusal arcxRefusalError, start time.Time, onFail func(string)) {
	if cancel != nil {
		cancel()
	}
	metrics.Get().RecordQueryFailure(metrics.QueryEngineArcx, time.Since(start).Microseconds())
	text := arcxRefusalClientText(h.logger, refusal)
	if onFail != nil {
		onFail(text)
	}
	_ = c.Status(arcxRefusalStatus).JSON(fiber.Map{
		"success": false,
		"error":   text,
	})
}
