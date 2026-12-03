package api

import (
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
)

const maxExactFloat64Int = 1 << 53

func decimal128ToFloat64(v decimal128.Num, scale int32) float64 {
	if scale >= 0 && scale <= 22 {
		hi, lo := v.HighBits(), v.LowBits()
		if (hi == 0 && lo <= maxExactFloat64Int) || (hi == -1 && int64(lo) >= -maxExactFloat64Int) {
			return float64(int64(lo)) / math.Pow10(int(scale))
		}
	}
	f, err := strconv.ParseFloat(v.ToString(scale), 64)
	if err != nil {
		return v.ToFloat64(scale)
	}
	return f
}

func decimal256ToFloat64(v decimal256.Num, scale int32) float64 {
	f, err := strconv.ParseFloat(v.ToString(scale), 64)
	if err != nil {
		return v.ToFloat64(scale)
	}
	return f
}
