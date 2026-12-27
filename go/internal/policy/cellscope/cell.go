package cellscope

import (
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const MaxCellScope = 255

const MaxClass = MaxCellScope - 1 - 64

func ValidCellScope(scope string) bool {
	if scope == "" || len(scope) > MaxCellScope || scope == "." || scope == ".." {
		return false
	}
	for i := 0; i < len(scope); i++ {
		b := scope[i]
		if !arith.IsASCIIAlnum(b) && b != '_' && b != '-' && b != '.' && b != ':' && b != '$' {
			return false
		}
	}
	return true
}

func ValidClass(class string) bool {
	return len(class) <= MaxClass && ValidCellScope(class) && !strings.Contains(class, ":")
}
