package arcxrouter

import (
	"strings"
	"testing"
)

// rt-2: every real way to change or depend on the session time zone, collation or
// null order still trips its guard — on tokens, through the substring fallback, or
// both — in every case and whitespace variant.
func TestSessionSettingGuardCatchesEveryRealForm(t *testing.T) {
	cases := []struct {
		sql  string
		want settingGuard
	}{
		// tz: statements (census-only upstream), calls, AT/WITH TIME ZONE, literals.
		{"SET TimeZone='America/New_York'; SELECT count(*) FROM cpu", guardTZ},
		{"SET timezone = 'UTC'", guardTZ},
		{"SET SESSION TimeZone TO 'UTC'", guardTZ},
		{"RESET timezone", guardTZ},
		{"PRAGMA timezone", guardTZ},
		{"SELECT count(*) FROM cpu WHERE time AT TIME ZONE 'UTC' > now()", guardTZ},
		{"SELECT count(*) FROM cpu WHERE time AT\n\tTIME\t\n ZONE 'UTC' > 1", guardTZ},
		{"SELECT CAST(time AS TIMESTAMP WITH TIME ZONE) FROM cpu", guardTZ},
		{"SELECT timezone('America/New_York', time) FROM cpu", guardTZ},
		{"SELECT TimeZone ('UTC', time) FROM cpu", guardTZ},
		{"SELECT time.timezone('UTC') FROM cpu", guardTZ},
		{"SELECT main.timezone('UTC', time) FROM cpu", guardTZ},
		{"SELECT timezone_hour(time), count(*) FROM cpu GROUP BY 1", guardTZ},
		{"SELECT timezone_minute(time) FROM cpu", guardTZ},
		{"SELECT * FROM pg_timezone_names()", guardTZ},
		{"SELECT extract(timezone FROM time) FROM cpu", guardTZ},
		{"SELECT extract(timezone_hour FROM time) FROM cpu", guardTZ},
		{"SELECT date_part('timezone_hour', time) FROM cpu", guardTZ},
		{"SELECT current_setting('TimeZone')", guardTZ},
		{"SELECT current_setting('timezone'), count(*) FROM cpu", guardTZ},
		{"SELECT current_setting('Time'\n'Zone')", guardTZ}, // DuckDB joins adjacent literals
		{"SELECT count(*) FROM cpu WHERE note = 'time  zone'", guardTZ},
		{"SELECT count(*) FROM cpu WHERE kind = 'timezone'", guardTZ},
		{"SELECT tags[current_setting('timezone')] FROM cpu", guardTZ},
		// The fallbacks: unlexable (quoted identifier, `--`), and any block comment.
		{`SELECT "TimeZone" FROM cpu`, guardTZ},
		{"SELECT count(*) FROM cpu -- timezone", guardTZ},
		{"SELECT timezone/**/('UTC', time) FROM cpu", guardTZ},
		{"SELECT count(*) FROM cpu WHERE time AT TIME/**/ZONE 'UTC' > 1", guardTZ},
		{"SELECT 7 //* timezone */ 2 FROM cpu", guardTZ},
		// collation
		{"SELECT host FROM cpu WHERE host < 'm' COLLATE NOCASE", guardCollation},
		{"SELECT host FROM cpu ORDER BY host COLLATE nocase", guardCollation},
		{"SET default_collation='nocase'; SELECT host FROM cpu WHERE host < 'm'", guardCollation},
		{"SET default_collation = 'nocase'", guardCollation},
		{"SELECT host FROM cpu ORDER BY icu_collate_de(host)", guardCollation},
		{"SELECT collate_de(host) FROM cpu", guardCollation},
		{"SELECT current_setting('default_collation')", guardCollation},
		// null order
		{"SET default_null_order='nulls_first'", guardNullOrder},
		{"PRAGMA null_order='nulls_first'", guardNullOrder},
		{"SET default_order = 'desc'", guardNullOrder},
		{"SELECT current_setting('default_null_order')", guardNullOrder},
	}
	for _, c := range cases {
		if got := sessionSettingGuard(c.sql); got != c.want {
			t.Errorf("guard=%d, want %d: %q", got, c.want, c.sql)
		}
		if _, ok := eligibleShape(c.sql); ok {
			t.Errorf("eligible despite its guard: %q", c.sql)
		}
	}
}

// rt-2: a column, tag or map key whose NAME merely contains a token routes exactly as
// the same query with a neutral name — the whole point of the slice.
func TestSessionSettingGuardPassesNamesThatOnlyContainAToken(t *testing.T) {
	cases := []struct{ sql, neutral string }{
		{"SELECT avg(ClientTimeZone) FROM hits", "SELECT avg(ClientNeutral) FROM hits"},
		{"SELECT device_timezone, count(*) FROM m GROUP BY device_timezone", "SELECT device_neutral, count(*) FROM m GROUP BY device_neutral"},
		{"SELECT timezone, avg(x) FROM m GROUP BY timezone", "SELECT neutral, avg(x) FROM m GROUP BY neutral"},
		{"SELECT count(*) FROM m WHERE tag = 'device_timezone'", "SELECT count(*) FROM m WHERE tag = 'device_neutral'"},
		{"SELECT collated_at, count(*) FROM m GROUP BY collated_at", "SELECT neutral_at, count(*) FROM m GROUP BY neutral_at"},
		{"SELECT default_ordering, count(*) FROM m GROUP BY default_ordering", "SELECT neutral_ordering, count(*) FROM m GROUP BY neutral_ordering"},
		{"SELECT null_ordered, count(*) FROM m GROUP BY null_ordered", "SELECT null_neutral, count(*) FROM m GROUP BY null_neutral"},
		{"SELECT min(time_zoned) FROM m", "SELECT min(time_neutral) FROM m"},
		// A map-subscript key is data, never a setting name (tech-lead decision).
		{"SELECT count(DISTINCT tags['timezone']) FROM m", "SELECT count(DISTINCT tags['neutral']) FROM m"},
		{"SELECT tags['TimeZone'] FROM m", "SELECT tags['Neutral'] FROM m"},
		{"SELECT Body FROM otel_logs WHERE LogAttributes['timezone'] IS NOT NULL", "SELECT Body FROM otel_logs WHERE LogAttributes['neutral'] IS NOT NULL"},
	}
	for _, c := range cases {
		if g := sessionSettingGuard(c.sql); g != guardNone {
			t.Errorf("guard=%d on a name that only contains a token: %q", g, c.sql)
		}
		_, ok := eligibleShape(c.sql)
		_, want := eligibleShape(c.neutral)
		if !want {
			t.Fatalf("the neutral twin must itself be eligible (test is vacuous): %q", c.neutral)
		}
		if ok != want {
			t.Errorf("eligible=%t, neutral twin %t: %q", ok, want, c.sql)
		}
	}
}

// rt-2 adversarial HIGH 1: the guard no longer catches every construct the old
// substring scan did by accident — so pin that the tz/collation constructs are ALSO
// outside every shape matcher's allow-list. If a future matcher admits `extract`,
// `date_part`, a tz function or a collation function, this fails before a wrong answer
// can ship, whatever the guard does.
func TestTZAndCollationConstructsStayOutsideTheMatchers(t *testing.T) {
	bases := []struct{ sql, hole, plain string }{
		{"SELECT HOLE, count(*) FROM cpu GROUP BY 1", "HOLE", "host"},
		{"SELECT min(HOLE) FROM cpu", "HOLE", "value"},
		{"SELECT count(*) FROM cpu WHERE HOLE > 1", "HOLE", "value"},
		{"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY HOLE", "HOLE", "host"},
		{"SELECT host FROM cpu WHERE host = 'a' ORDER BY HOLE LIMIT 5", "HOLE", "value"},
		{"SELECT avg(HOLE) FROM cpu", "HOLE", "value"},
	}
	for _, b := range bases {
		neutral := strings.Replace(b.sql, b.hole, b.plain, 1)
		if _, ok := matchShape(neutral); !ok {
			t.Fatalf("base must be eligible with a plain column (test is vacuous): %q", neutral)
		}
	}
	constructs := []string{
		"timezone('UTC', time)", "timezone_hour(time)", "timezone_minute(time)",
		"extract(timezone FROM time)", "extract(timezone_hour FROM time)",
		"date_part('timezone', time)", "date_part('timezone_hour', time)",
		"make_timestamptz(2024, 1, 1, 0, 0, 0, 'UTC')", "strftime(time, '%Z')",
		"icu_collate_de(host)", "collate_de(host)", "current_setting('TimeZone')",
		"current_setting('default_collation')", "time AT TIME ZONE 'UTC'",
		"CAST(time AS TIMESTAMP WITH TIME ZONE)", "time::TIMESTAMPTZ",
	}
	for _, b := range bases {
		for _, c := range constructs {
			sql := strings.Replace(b.sql, b.hole, c, 1)
			if _, ok := matchShape(sql); ok {
				t.Errorf("a shape matcher admits a tz/collation construct: %q", sql)
			}
		}
	}
}

// rt-2: a block comment is never eligible — the `/*` fallback relies on it.
func TestBlockCommentsAreNeverEligible(t *testing.T) {
	for _, sql := range []string{
		"SELECT count(*) FROM cpu /* x */",
		"SELECT /**/ count(*) FROM cpu",
		"SELECT host, count(*) FROM cpu GROUP BY host /* c */",
		"SELECT min(value) FROM cpu WHERE value > 1 /*'*/",
	} {
		if _, ok := matchShape(sql); ok {
			t.Errorf("a block comment became eligible: %q", sql)
		}
	}
}
