package cellhost

import (
	"strings"

	facetplace "github.com/Cell-Objects/mitosis-go/go/internal/facets/place"
)

func RoomOf(cell string) string { return facetplace.Room(cell) }

func ClassOf(cell string) string {
	class, _, _ := strings.Cut(RoomOf(cell), ":")
	return class
}
