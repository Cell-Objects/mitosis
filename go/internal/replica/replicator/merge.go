package replicator

import (
	"bytes"
	"io"
	"log/slog"

	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
)

type Row struct {
	TXID uint64
	Body []byte
}

func MergeL0Rows(rows []Row, log *slog.Logger) ([]byte, bool) {
	if len(rows) < 2 {
		return nil, false
	}
	readers := make([]io.Reader, len(rows))
	for i, row := range rows {
		if i > 0 && row.TXID != rows[i-1].TXID+1 {
			return nil, false
		}
		readers[i] = bytes.NewReader(row.Body)
	}
	var merged bytes.Buffer
	_, err := ltxfmt.Compact(&merged, readers, ltxfmt.CompactOptions{KeepSums: true})
	if err != nil {
		log.Warn("a tail did not merge; its rows go up one by one", "rows", len(rows), logline.Error(err))
		return nil, false
	}
	return merged.Bytes(), true
}
