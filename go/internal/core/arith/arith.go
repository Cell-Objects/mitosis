package arith

import (
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/option"
)

func MaybeEqual[T comparable](a, b option.Opt[T]) bool {
	if a.Ok != b.Ok {
		return false
	}
	return !a.Ok || a.Value == b.Value
}

func SatAddI64(a, b int64) int64 {
	sum := a + b
	if (a >= 0) == (b >= 0) && (sum >= 0) != (a >= 0) {
		if a >= 0 {
			return math.MaxInt64
		}
		return math.MinInt64
	}
	return sum
}

func SatMulI64(a, b int64) int64 {
	if a == 0 || b == 0 {
		return 0
	}
	product := a * b
	overflow := (a == -1 && b == math.MinInt64) || (b == -1 && a == math.MinInt64) || product/b != a
	if overflow {
		if (a < 0) == (b < 0) {
			return math.MaxInt64
		}
		return math.MinInt64
	}
	return product
}

func SatAddU16(a, b uint16) uint16 {
	sum := a + b
	if sum < a {
		return math.MaxUint16
	}
	return sum
}

func CheckedAddU64(a, b uint64) (sum uint64, ok bool) {
	sum = a + b
	if sum < a {
		return 0, false
	}
	return sum, true
}

func DivEuclidI64(a, b int64) int64 {
	quotient := a / b
	if a%b < 0 {
		quotient--
	}
	return quotient
}

func RemEuclidI64(a, b int64) int64 {
	remainder := a % b
	if remainder < 0 {
		remainder += b
	}
	return remainder
}

func ParseRustU64(text string) (uint64, bool) {
	value, err := strconv.ParseUint(strings.TrimPrefix(text, "+"), 10, 64)
	return value, err == nil
}

func ParseRustU32(text string) (uint32, bool) {
	value, err := strconv.ParseUint(strings.TrimPrefix(text, "+"), 10, 32)
	return uint32(value), err == nil
}

func ParseRustI64(text string) (int64, bool) {
	value, err := strconv.ParseInt(text, 10, 64)
	return value, err == nil
}

func SatAddU64(a, b uint64) uint64 {
	sum := a + b
	if sum < a {
		return math.MaxUint64
	}
	return sum
}

func SatSubU64(a, b uint64) uint64 {
	if b > a {
		return 0
	}
	return a - b
}

func CheckedMulU64(a, b uint64) (product uint64, ok bool) {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return 0, false
	}
	return lo, true
}

func SatMulU64(a, b uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	if hi != 0 {
		return math.MaxUint64
	}
	return lo
}

func SatSubU32(a, b uint32) uint32 {
	if b > a {
		return 0
	}
	return a - b
}

func SatAddUint(a, b uint) uint {
	sum := a + b
	if sum < a {
		return math.MaxUint
	}
	return sum
}

func SatSubUint(a, b uint) uint {
	if b > a {
		return 0
	}
	return a - b
}

func SatMulUint(a, b uint) uint {
	hi, lo := bits.Mul(a, b)
	if hi != 0 {
		return math.MaxUint
	}
	return lo
}

func CheckedSubU64(a, b uint64) (difference uint64, ok bool) {
	if b > a {
		return 0, false
	}
	return a - b, true
}
