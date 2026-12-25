package takeover

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
)

func (r *Recoverer) declareBundleLoss(ctx context.Context, key string, located []bundle.Row, reason string) error {
	if !r.declared.add(key) {
		return nil
	}
	type lostRow struct {
		Cell      string `json:"cell"`
		CellEpoch uint64 `json:"cell_epoch"`
		Txid      uint64 `json:"txid"`
	}
	lost := []lostRow{}
	for _, row := range located {
		lost = append(lost, lostRow{row.Cell, row.CellEpoch, row.TXID})
	}
	body, err := json.Marshal(struct {
		Session      string    `json:"session"`
		Bundle       string    `json:"bundle"`
		DeclaredAtMs uint64    `json:"declared_at_ms"`
		DeclaredBy   string    `json:"declared_by"`
		Reason       string    `json:"reason"`
		Rows         []lostRow `json:"rows"`
		Note         string    `json:"note"`
	}{r.Session, key, r.Clock.WallMs(), r.self.String(), reason, lost,
		"a retained bundle this session wrote could not be read back; an acknowledged row it carried that the per-cell layout does not cover is unrecovered"})
	if err == nil {
		name := key[strings.LastIndexByte(key, '/')+1:]
		err = r.Bucket.Put(ctx, fmt.Sprintf("log/%s.bundle-%s.loss.json", r.Session, name), body)
	}
	if err != nil {
		r.declared.drop(key)
		return fmt.Errorf("declare the unreadable bundle %s: %w", key, err)
	}
	r.Log.Warn("declared a retained bundle this session cannot read back",
		"bundle", key, "reason", reason, "rows", len(located))
	return nil
}
