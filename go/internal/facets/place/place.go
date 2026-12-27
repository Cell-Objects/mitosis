package place

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

const (
	folder = "/facets"
	below  = folder + "/"
)

type Number struct {
	Epoch uint64
	Rest  uint64
}

func (n Number) String() string { return fmt.Sprintf("%d-%016x", n.Epoch, n.Rest) }

func ParseNumber(text string) (Number, error) {
	epoch, rest, _ := strings.Cut(text, "-")
	var n Number
	var errEpoch, errRest error
	n.Epoch, errEpoch = strconv.ParseUint(epoch, 10, 64)
	n.Rest, errRest = strconv.ParseUint(rest, 16, 64)
	if errEpoch != nil || errRest != nil || n.Epoch == 0 || n.String() != text {
		return Number{}, fmt.Errorf("not a facet's number: %.40q", text)
	}
	return n, nil
}

func Of(parent string, number Number) string { return parent + below + number.String() }

func Folder(parent string) string { return parent + folder }

const lost = "lost-"

func Lost(room string) string { return "cells/" + Folder(room) + "/" + lost }

func LostBy(room, session string) string { return Lost(room) + url.PathEscape(session) + ".json" }

func IsLost(name string) bool { return strings.HasPrefix(name, lost) }

func Room(place string) string {
	room, _, _ := strings.Cut(place, below)
	return room
}

func IsFacet(place string) bool { return strings.Contains(place, below) }

func Above(place string) []string {
	parts := strings.Split(place, below)
	var above []string
	for end := len(place); len(parts) > 1; parts = parts[:len(parts)-1] {
		end -= len(below) + len(parts[len(parts)-1])
		above = append(above, place[:end])
	}
	return above
}

func Depth(place string) int { return strings.Count(place, below) }

func Made(place string) uint64 {
	at := strings.LastIndex(place, below)
	if at < 0 {
		return 0
	}
	number, _ := ParseNumber(place[at+len(below):])
	return number.Epoch
}

func Check(name string) error {
	parts := strings.Split(name, below)
	if parts[0] == "" || strings.Contains(parts[0], "/") {
		return fmt.Errorf("not the name of a stream: %.80q", name)
	}
	for _, part := range parts[1:] {
		if _, err := ParseNumber(part); err != nil {
			return fmt.Errorf("not the name of a stream: %.80q", name)
		}
	}
	return nil
}

func IsBelow(place, above string) bool {
	rest, ok := strings.CutPrefix(place, above)
	return ok && strings.HasPrefix(rest, below)
}
