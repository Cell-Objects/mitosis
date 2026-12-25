package actorport

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
)

type Storage struct {
	Path         string
	VFS          string
	Unreplicated bool
}

var ErrNotResident = errors.New("the cell is not resident at this epoch")

func notResident(cell string, epoch uint64) error {
	return fmt.Errorf("%s epoch %d: %w", cell, epoch, ErrNotResident)
}

func Path(root, cell string, epoch uint64) string {
	return filepath.Join(root, filepath.FromSlash(cell), "ltx", "e"+strconv.FormatUint(epoch, 10), "db.sqlite")
}
