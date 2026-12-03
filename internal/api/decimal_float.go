package api

import (
	"fmt"
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

// decimal128ToFloat64 parses the exact decimal representation instead of
// multiplying its unscaled value by a floating-point power-of-ten reciprocal.
// Parsing decimal text rounds directly to the nearest float64.
func decimal128ToFloat64(value decimal128.Num, scale int32) (float64, error) {
	// Avoid formatting and parsing in the common case. These powers of ten are
	// exactly representable as float64, and Float64 is exact for integers up to
	// 53 bits, so the single multiply or divide performs the correctly rounded
	// conversion.
	if scale >= -22 && scale <= 22 {
		unscaled := value.BigInt()
		if unscaled.BitLen() <= 53 {
			asFloat, _ := unscaled.Float64()
			switch {
			case scale > 0:
				return asFloat / math.Pow10(int(scale)), nil
			case scale < 0:
				return asFloat * math.Pow10(int(-scale)), nil
			default:
				return asFloat, nil
			}
		}
	}

	text := value.ToString(scale)
	converted, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, fmt.Errorf("convert decimal %q to float64: %w", text, err)
	}
	return converted, nil
}
