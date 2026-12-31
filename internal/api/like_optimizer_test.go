package api

import (
	"database/sql"
	"testing"
)

func TestOptimizeLikePatterns(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
		changed  bool
	}{
		{
			name:     "no LIKE clause - unchanged",
			input:    "SELECT * FROM hits WHERE id = 1",
			expected: "SELECT * FROM hits WHERE id = 1",
			changed:  false,
		},
		{
			name:     "no WHERE clause - unchanged",
			input:    "SELECT * FROM hits",
			expected: "SELECT * FROM hits",
			changed:  false,
		},
		{
			name:     "Q22: URL LIKE then SearchPhrase empty check",
			input:    "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
			expected: "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' AND URL LIKE '%google%' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
			changed:  true,
		},
		{
			name:     "Q23: Title LIKE + URL NOT LIKE + SearchPhrase empty",
			input:    "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
			expected: "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' AND Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
			changed:  true,
		},
		{
			name:     "empty check already first - unchanged",
			input:    "SELECT * FROM hits WHERE SearchPhrase <> '' AND URL LIKE '%google%'",
			expected: "SELECT * FROM hits WHERE SearchPhrase <> '' AND URL LIKE '%google%'",
			changed:  false,
		},
		{
			name:     "single LIKE without empty check - unchanged",
			input:    "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
			expected: "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
			changed:  false,
		},
		{
			name:     "prefix LIKE (not infix) - unchanged",
			input:    "SELECT * FROM hits WHERE URL LIKE 'http%' AND SearchPhrase <> ''",
			expected: "SELECT * FROM hits WHERE SearchPhrase <> '' AND URL LIKE 'http%'",
			changed:  true,
		},
		{
			name:     "case insensitive - handles lowercase",
			input:    "select * from hits where url like '%google%' and searchphrase <> ''",
			expected: "select * from hits where searchphrase <> '' and url like '%google%'",
			changed:  true,
		},
		{
			name:     "multiple empty checks - moves last one",
			input:    "SELECT * FROM hits WHERE Title <> '' AND URL LIKE '%google%' AND SearchPhrase <> '' LIMIT 10",
			expected: "SELECT * FROM hits WHERE SearchPhrase <> '' AND Title <> '' AND URL LIKE '%google%' LIMIT 10",
			changed:  true,
		},
		{
			name:     "empty check without LIKE - unchanged (no benefit)",
			input:    "SELECT * FROM hits WHERE id = 1 AND status = 'active' AND name <> '' GROUP BY id",
			expected: "SELECT * FROM hits WHERE id = 1 AND status = 'active' AND name <> '' GROUP BY id",
			changed:  false,
		},
		{
			name:     "Q42-style query - no LIKE, no change",
			input:    "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 GROUP BY WindowClientWidth, WindowClientHeight",
			expected: "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 GROUP BY WindowClientWidth, WindowClientHeight",
			changed:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, changed := OptimizeLikePatterns(tt.input)
			if result != tt.expected {
				t.Errorf("OptimizeLikePatterns() result = %q, expected %q", result, tt.expected)
			}
			if changed != tt.changed {
				t.Errorf("OptimizeLikePatterns() changed = %v, expected %v", changed, tt.changed)
			}
		})
	}
}

// A condition is reordered only where the empty check is ANDed with everything
// it moves past (#2148).
func TestLikeReorderKeepsTheConditionsMeaning(t *testing.T) {
	for _, where := range []string{
		"a LIKE '%mat%' OR b = 1 AND c <> ''",
		"b = 1 OR a LIKE '%mat%' AND c <> '' ORDER BY id",
		"a LIKE '%mat%' or b = 1 AND c <> '' LIMIT 5",
		"(a LIKE '%mat%' OR b = 1) AND c <> ''",
		"b = 1 AND a LIKE '%x%' AND d BETWEEN 1 AND c <> ''",
		"a LIKE '%mat%' UNION ALL SELECT id FROM t WHERE b = 1 AND c <> ''",
		"id IN (SELECT id FROM t WHERE a LIKE '%mat%') AND c <> ''",
		"a LIKE '%mat%' GROUP BY id HAVING count(*) > 0 AND c <> ''",
		"NOT a LIKE '%mat%' AND c <> ''",
		"a LIKE '%mat%' AND c <> '' || 'x'",
	} {
		sql := "SELECT id FROM t WHERE " + where
		if got, changed := OptimizeLikePatterns(sql); changed {
			t.Errorf("reordered\n in:  %s\n out: %s", sql, got)
		}
	}
	inner := "SELECT id FROM (SELECT * FROM t WHERE a LIKE '%mat%') WHERE b = 1 AND c <> ''"
	if got, changed := OptimizeLikePatterns(inner); changed {
		t.Errorf("moved a check into a subquery: %s", got)
	}
	// Still reordered: the check stays within its own AND group.
	for in, want := range map[string]string{
		"a LIKE '%mat%' AND c <> '' OR b = 1":        "c <> '' AND a LIKE '%mat%' OR b = 1",
		"b >= -1.5 AND a NOT LIKE '%m%' AND c <> ''": "c <> '' AND b >= -1.5 AND a NOT LIKE '%m%'",
	} {
		if got, _ := OptimizeLikePatterns("SELECT id FROM t WHERE " + in); got != "SELECT id FROM t WHERE "+want {
			t.Errorf("%s: got %s", in, got)
		}
	}
}

// Every reorder returns the same rows as the statement as written, over all
// combinations of a set of predicates joined by AND and OR (#2148).
func TestLikeReorderReturnsTheSameRows(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t AS SELECT row_number() OVER () AS id, * FROM
		(VALUES ('match'), ('other'), (''), (NULL)) x(a), (VALUES (0), (1), (NULL)) y(b), (VALUES (''), ('x'), (NULL)) z(c)`); err != nil {
		t.Fatal(err)
	}
	rows := func(q string) string {
		var out sql.NullString
		if err := db.QueryRow("SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM (" + q + ")").Scan(&out); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return out.String
	}
	preds := []string{"a LIKE '%mat%'", "a NOT LIKE '%oth%'", "b = 1", "c <> ''", "a <> ''", "(b = 0 OR c = 'x')", "NOT b = 1", "c <> '' || 'x'"}
	ops := []string{" AND ", " OR "}
	changed := 0
	for _, p1 := range preds {
		for _, o1 := range ops {
			for _, p2 := range preds {
				for _, o2 := range ops {
					for _, p3 := range preds {
						q := "SELECT id FROM t WHERE " + p1 + o1 + p2 + o2 + p3
						got, did := OptimizeLikePatterns(q)
						if !did {
							continue
						}
						changed++
						if want, have := rows(q), rows(got); want != have {
							t.Errorf("%s\n rewritten: %s\n rows %s, want %s", q, got, have, want)
						}
					}
				}
			}
		}
	}
	if changed == 0 {
		t.Error("nothing was reordered")
	}
}

func BenchmarkOptimizeLikePatterns(b *testing.B) {
	queries := []string{
		"SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
		"SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
		"SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
		"SELECT * FROM hits WHERE id = 1",
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, q := range queries {
			OptimizeLikePatterns(q)
		}
	}
}
