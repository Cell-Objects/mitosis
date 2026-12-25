package place

import (
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/peer"
)

type ID struct{ id string }

const idBytes = 16

func NewID(random io.Reader) (ID, error) {
	raw := make([]byte, idBytes)
	if _, err := io.ReadFull(random, raw); err != nil {
		return ID{}, fmt.Errorf("draw a place id: %w", err)
	}
	return ID{hex.EncodeToString(raw)}, nil
}

var errNotAnID = errors.New("a place id is 32 lowercase hexadecimal digits")

func ParseID(text string) (ID, error) {
	if len(text) != 2*idBytes {
		return ID{}, errNotAnID
	}
	for i := range len(text) {
		if b := text[i]; (b < '0' || b > '9') && (b < 'a' || b > 'f') {
			return ID{}, errNotAnID
		}
	}
	return ID{text}, nil
}

func (p ID) String() string { return p.id }

func (p ID) IsZero() bool { return p.id == "" }

func (p ID) MarshalText() ([]byte, error) {
	if p.IsZero() {
		return nil, errors.New("no place id to write")
	}
	return []byte(p.id), nil
}

func (p *ID) UnmarshalText(text []byte) error {
	id, err := ParseID(string(text))
	if err != nil {
		return err
	}
	*p = id
	return nil
}

type Run struct{ run string }

var errNotARun = errors.New("a run is 1 to 128 ASCII letters, digits, '_', '-' or '.'")

func ParseRun(text string) (Run, error) {
	if !peer.ValidIdentity(text) {
		return Run{}, errNotARun
	}
	return Run{text}, nil
}

func (r Run) String() string { return r.run }

func (r Run) IsZero() bool { return r.run == "" }

func (r Run) MarshalText() ([]byte, error) {
	if r.IsZero() {
		return nil, errors.New("no run to write")
	}
	return []byte(r.run), nil
}

func (r *Run) UnmarshalText(text []byte) error {
	run, err := ParseRun(string(text))
	if err != nil {
		return err
	}
	*r = run
	return nil
}

type Names struct {
	Place ID  `json:"place"`
	Run   Run `json:"run"`
}

func (n Names) IsZero() bool { return n.Place.IsZero() && n.Run.IsZero() }

func (n Names) String() string {
	if n.IsZero() {
		return "nobody"
	}
	return "place " + n.Place.String() + " run " + n.Run.String()
}
