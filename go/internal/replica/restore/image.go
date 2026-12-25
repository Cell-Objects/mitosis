package restore

import (
	"errors"
	"fmt"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
)

func buildImage(files [][]byte) (image []byte, sum ltx.Checksum, err error) {
	if len(files) == 0 {
		return nil, 0, errors.New("cannot build a database from no LTX files")
	}
	var pageSize, commit, lock uint32
	var before ltx.TXID
	merged := map[uint32][]byte{}
	for i, body := range files {
		file, err := ltxfmt.DecodeFile(body)
		if err != nil {
			return nil, 0, err
		}
		header := file.Header
		if i == 0 {
			pageSize, lock = header.PageSize, header.LockPgno()
		} else if header.PageSize != pageSize {
			return nil, 0, fmt.Errorf("input files have mismatched page sizes: %d != %d", pageSize, header.PageSize)
		}
		follows := i > 0 && header.MinTXID == before+1
		if follows && sum != 0 && !header.NoChecksum() && header.PreApplyChecksum != sum {
			return nil, 0, fmt.Errorf("save %s goes on from another database than save %s left: %w", header.MinTXID, before, ltxerr.ErrChecksumMismatch)
		}
		before, sum = header.MaxTXID, file.Trailer.PostApplyChecksum
		for _, page := range file.Pages {
			merged[page.Pgno] = page.Data
		}
		for at := uint64(commit) + 1; at <= uint64(header.Commit); at++ {
			if pgno := uint32(at); pgno != lock && merged[pgno] == nil {
				return nil, 0, fmt.Errorf("missing newly committed page %d in LTX transaction %s (database grew from %d to %d pages)",
					pgno, header.MaxTXID, commit, header.Commit)
			}
		}
		for pgno := header.Commit + 1; pgno <= commit; pgno++ {
			delete(merged, pgno)
		}
		commit = header.Commit
	}

	image = make([]byte, uint64(commit)*uint64(pageSize))
	for i := uint64(0); i < uint64(commit); i++ {
		pgno := uint32(i) + 1
		if pgno == lock {
			continue
		}
		page := merged[pgno]
		if page == nil {
			return nil, 0, fmt.Errorf("missing page %d in restore plan (incomplete backup)", pgno)
		}
		copy(image[i*uint64(pageSize):], page)
	}
	return image, sum, nil
}
