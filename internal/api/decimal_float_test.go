package api

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
)

func TestDecimalToFloat64CorrectlyRounded(t *testing.T) {
	cases := []struct {
		unscaled int64
		scale    int32
		want     float64
	}{
		{2222535, 2, 22225.35},
		{2032635, 2, 20326.35},
		{1154005, 2, 11540.05},
		{-2222535, 2, -22225.35},
		{0, 2, 0},
		{12345678901234567, 4, 1234567890123.4568},
	}
	for _, tc := range cases {
		got128 := decimal128ToFloat64(decimal128.FromI64(tc.unscaled), tc.scale)
		if got128 != tc.want {
			t.Errorf("decimal128ToFloat64(%d, %d) = %.17g, want %.17g", tc.unscaled, tc.scale, got128, tc.want)
		}
		got256 := decimal256ToFloat64(decimal256.FromI64(tc.unscaled), tc.scale)
		if got256 != tc.want {
			t.Errorf("decimal256ToFloat64(%d, %d) = %.17g, want %.17g", tc.unscaled, tc.scale, got256, tc.want)
		}
	}
}
