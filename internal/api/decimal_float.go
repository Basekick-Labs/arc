package api

import (
	"fmt"
	"math"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

// decimal128ToFloat64 returns the float64 nearest to the decimal value
// (#2014). arrow-go's Num.ToFloat64 and compute.CastArray multiply the
// unscaled value by a floating-point power-of-ten reciprocal, which is not
// correctly rounded: 2222535 at scale 2 came back as 22225.350000000002.
//
// Fast path: an unscaled magnitude below 2^53 converts to float64 exactly, and
// 10^k is exact in float64 for k <= 22, so one IEEE division (or
// multiplication, for a negative scale) is correctly rounded. It reads the
// two 64-bit words directly: this runs once per value of every DECIMAL query
// result column, and a big.Int here cost two allocations per value and made a
// 5M-row result about 2.7x slower than the cast it replaces.
//
// Anything else formats the exact decimal text and parses it, which
// strconv.ParseFloat rounds correctly. A scale outside +-38 is refused with an
// error: decimal128's ToString panics on one, and a Parquet file can declare
// one (pqarrow checks a decimal's precision, not its scale). Within it the
// parse cannot fail (the magnitude stays far inside the float64 range); its
// error is returned rather than ignored all the same.
func decimal128ToFloat64(value decimal128.Num, scale int32) (float64, error) {
	if err := checkDecimal128Scale(scale); err != nil {
		return 0, err
	}
	if scale >= -22 && scale <= 22 {
		abs, neg := value, value.Sign() < 0
		if neg {
			// The minimum value, -2^127, negates to itself; its high word is
			// non-zero, so it takes the slow path below.
			abs = value.Negate()
		}
		if abs.HighBits() == 0 && abs.LowBits() < 1<<53 {
			f := float64(abs.LowBits())
			switch {
			case scale > 0:
				f /= math.Pow10(int(scale))
			case scale < 0:
				f *= math.Pow10(int(-scale))
			}
			if neg {
				f = -f
			}
			return f, nil
		}
	}

	text := value.ToString(scale)
	converted, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return 0, fmt.Errorf("convert decimal %q to float64: %w", text, err)
	}
	return converted, nil
}

// checkDecimal128Scale refuses a scale decimal128 cannot format: its
// ToString, Rescale and scale tables cover -38..38 and panic past it.
func checkDecimal128Scale(scale int32) error {
	if scale < -decimal128.MaxScale || scale > decimal128.MaxScale {
		return fmt.Errorf("decimal scale %d is outside the supported range -%d..%d", scale, decimal128.MaxScale, decimal128.MaxScale)
	}
	return nil
}
