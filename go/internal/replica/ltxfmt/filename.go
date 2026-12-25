package ltxfmt

import (
	"strconv"
	"strings"

	"github.com/superfly/ltx"
)

func ParseFilename(name string) (minTXID, maxTXID ltx.TXID, ok bool) {
	stem, ok := strings.CutSuffix(name, ".ltx")
	if !ok {
		return 0, 0, false
	}
	first, second, ok := strings.Cut(stem, "-")
	if !ok || len(first) != 16 || len(second) != 16 {
		return 0, 0, false
	}
	low, err1 := strconv.ParseUint(strings.TrimPrefix(first, "+"), 16, 64)
	high, err2 := strconv.ParseUint(strings.TrimPrefix(second, "+"), 16, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return ltx.TXID(low), ltx.TXID(high), true
}
