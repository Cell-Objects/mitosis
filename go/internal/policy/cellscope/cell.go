package cellscope

import "github.com/Cell-Objects/mitosis-go/go/internal/core/arith"

const MaxCellScope = 255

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
