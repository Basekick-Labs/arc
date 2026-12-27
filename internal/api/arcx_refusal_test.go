package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// UNTAGGED: the response half of cf-1 compiles in every build.

const refusalDetail = "decode /data/arc/db1/cpu/2026/11/16/12/f.parquet: row group 0 column secret_col page 0: SNAPPY preamble says 8007 bytes, the header 1073741824; corrupt file"

func testRefusal() *arcxengine.ErrCorrupt {
	return &arcxengine.ErrCorrupt{Kind: arcxengine.KindPage, Msg: "a page contradicts its header or the Parquet format", Detail: refusalDetail}
}

func arcxFailures() int64 {
	snap := metrics.Get().Snapshot()["query_engine_executions"].(map[string]map[string]int64)
	var n int64
	for k, v := range snap[metrics.QueryEngineArcx] {
		if strings.Contains(k, "error") || strings.Contains(k, "fail") {
			n += v
		}
	}
	return n
}

// An entry refusal: 500 in the request's wire format, the client line only (no
// path, no column), cancel called, the registry failed, an arcx failure counted.
func TestRespondArcxRefusal(t *testing.T) {
	want := testRefusal().ClientMessage()
	for _, wire := range []string{"json", "msgpack", "arrow"} {
		h := &QueryHandler{logger: zerolog.Nop()}
		var failMsg string
		canceled := false
		cancel := context.CancelFunc(func() { canceled = true })
		app := fiber.New()
		app.Post("/q", func(c *fiber.Ctx) error {
			if wire == "msgpack" {
				c.Locals(wireFormatLocalsKey, wireFormatMsgPack)
			}
			if wire == "arrow" {
				h.respondArcxArrowRefusal(c, cancel, testRefusal(), time.Now(), func(m string) { failMsg = m })
			} else {
				h.respondArcxRefusal(c, cancel, testRefusal(), time.Now(), func(m string) { failMsg = m })
			}
			return nil
		})
		before := arcxFailures()
		resp, err := app.Test(httptest.NewRequest("POST", "/q", nil))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != fiber.StatusInternalServerError {
			t.Fatalf("%s: status %d, want 500", wire, resp.StatusCode)
		}
		var got string
		switch wire {
		case "msgpack":
			var m map[string]interface{}
			if err := msgpack.Unmarshal(body, &m); err != nil {
				t.Fatalf("msgpack body: %v", err)
			}
			got, _ = m["error"].(string)
		default:
			var m map[string]interface{}
			if err := json.Unmarshal(body, &m); err != nil {
				t.Fatalf("%s body %q: %v", wire, body, err)
			}
			if m["success"] != false {
				t.Fatalf("%s: success = %v", wire, m["success"])
			}
			got, _ = m["error"].(string)
		}
		if got != want {
			t.Fatalf("%s: error %q, want %q", wire, got, want)
		}
		for _, leak := range []string{"/data/arc", "f.parquet", "secret_col", "row group"} {
			if strings.Contains(string(body), leak) {
				t.Fatalf("%s: the detail reached the client (%q): %s", wire, leak, body)
			}
		}
		if !canceled || failMsg != want {
			t.Fatalf("%s: cancel %v, registry %q", wire, canceled, failMsg)
		}
		if arcxFailures() != before+1 {
			t.Fatalf("%s: arcx failures %d → %d, want +1", wire, before, arcxFailures())
		}
	}
}

// A refusal mid-drain (after the first batch) keeps the msgpack drain's 500, with
// the refusal's client line through the transcoder's %w wrapping, never its detail.
func TestRespondArcxMsgPackDrainErrorOnARefusal(t *testing.T) {
	derr := fmt.Errorf("arrow reader error after 1000 rows: %w", testRefusal())
	for _, wire := range []bool{true, false} {
		status, retryAfter, body, failMsg := drainErrorResponse(t, derr, wire)
		want := testRefusal().ClientMessage()
		if status != fiber.StatusInternalServerError || retryAfter != "" {
			t.Fatalf("msgpack=%v: status %d Retry-After %q", wire, status, retryAfter)
		}
		if !strings.Contains(body, want) || strings.Contains(body, "/data/arc") || strings.Contains(body, "secret_col") {
			t.Fatalf("msgpack=%v: body %q", wire, body)
		}
		if failMsg != want {
			t.Fatalf("msgpack=%v: registry got %q", wire, failMsg)
		}
	}
}

// The transcoders' truncation reason and the Arrow IPC trailer are
// SanitizeErrText(streamErr.Error()), whose first line is the refusal's client line.
func TestArcxRefusalTruncationReasonIsTheClientLine(t *testing.T) {
	c := &arcxengine.ErrCorrupt{Kind: arcxengine.KindPage, Msg: "a page contradicts its header or the Parquet format", Detail: "f.parquet"}
	streamErr := fmt.Errorf("arrow reader error after 3 rows: %w", c)
	reason := sqlutil.SanitizeErrText(streamErr.Error())
	if reason != "arrow reader error after 3 rows: "+c.ClientMessage() {
		t.Fatalf("reason %q", reason)
	}
	if r, ok := arcxRefusalOf(streamErr); !ok || r == nil {
		t.Fatal("arcxRefusalOf must see through %w")
	}
}
