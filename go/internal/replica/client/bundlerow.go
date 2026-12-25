package client

import (
	"context"

	"github.com/Cell-Objects/mitosis-go/go/internal/replica/bundle"
)

type LocatedRow struct {
	Source string
	Row    bundle.Row
}

type BundleFetcher interface {
	Rows(ctx context.Context) ([]LocatedRow, error)
	Fetch(ctx context.Context, row LocatedRow) ([]byte, error)
}
