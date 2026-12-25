package layout

import (
	"fmt"
	"path"
	"strconv"
	"strings"

	"github.com/superfly/ltx"
)

func Dir(root string) string { return path.Join(root, "ltx") }

func LevelDir(root string, level int) string {
	return path.Join(Dir(root), strconv.Itoa(level))
}

func FilePath(root string, level int, minTXID, maxTXID ltx.TXID) string {
	return path.Join(LevelDir(root, level), ltx.FormatFilename(minTXID, maxTXID))
}

func CellPrefix(fleetPrefix, cell string) string {
	return fleetPrefix + "cells/" + cell + "/ltx"
}

func EpochPrefix(fleetPrefix, cell string, epoch uint64) string {
	return CellPrefix(fleetPrefix, cell) + "/e" + strconv.FormatUint(epoch, 10)
}

func ParseEpochDir(name string) (uint64, bool) {
	digits, ok := strings.CutPrefix(name, "e")
	if !ok {
		return 0, false
	}
	epoch, err := strconv.ParseUint(strings.TrimPrefix(digits, "+"), 10, 64)
	return epoch, err == nil
}

func ObjectKey(prefix string, level int, minTXID, maxTXID ltx.TXID) string {
	return EncodeKey(fmt.Sprintf("%s/%04x/%s", prefix, level, ltx.FormatFilename(minTXID, maxTXID)))
}

func LevelPrefix(prefix string, level int) string {
	return EncodeKey(fmt.Sprintf("%s/%04x", prefix, level)) + "/"
}

func SeekKey(prefix string, level int, seek ltx.TXID) string {
	return LevelPrefix(prefix, level) + seek.String()
}

func RootPrefix(prefix string) string {
	key := EncodeKey(prefix)
	if key == "" {
		return ""
	}
	return key + "/"
}

func EncodeKey(key string) string {
	var b strings.Builder
	for segment := range strings.SplitSeq(key, "/") {
		if segment == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		if segment == "." || segment == ".." {
			b.WriteString(strings.ReplaceAll(segment, ".", "%2E"))
			continue
		}
		for i := 0; i < len(segment); i++ {
			if c := segment[i]; c < 0x20 || c >= 0x7f || strings.IndexByte("\\{^}%`]\">[~<#|*?", c) >= 0 {
				fmt.Fprintf(&b, "%%%02X", c)
			} else {
				b.WriteByte(c)
			}
		}
	}
	return b.String()
}
