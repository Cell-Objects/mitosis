package shelf

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strconv"
	"time"

	"github.com/superfly/ltx"

	"github.com/Cell-Objects/mitosis-go/go/internal/history/contents"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/layout"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxerr"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/ltxfmt"
	"github.com/Cell-Objects/mitosis-go/go/internal/replica/store"
)

var ErrTaken = errors.New("something else is there already")

const (
	noteName = "note.json"
	mostKeys = 1000
)

type Shelf struct {
	bucket store.Store
	prefix string
	room   string
}

func New(bucket store.Store, prefix, room string) Shelf { return Shelf{bucket, prefix, room} }

func (s Shelf) Key(p contents.Package) string {
	return layout.ObjectKey(s.folder(p.Folder), p.Level, ltx.TXID(p.From), ltx.TXID(p.To))
}

func (s Shelf) folder(number uint64) string { return layout.EpochPrefix(s.prefix, s.room, number) }

func (s Shelf) noteKey(folder uint64) string {
	return layout.EncodeKey(s.folder(folder) + "/" + noteName)
}

func (s Shelf) list(ctx context.Context, options store.ListOptions, each func(store.Page)) error {
	for {
		page, err := s.bucket.List(ctx, options)
		if err != nil {
			return err
		}
		each(page)
		if page.NextToken == "" {
			return nil
		}
		options.Token = page.NextToken
	}
}

func (s Shelf) Folders(ctx context.Context) ([]uint64, error) {
	var folders []uint64
	err := s.list(ctx, store.ListOptions{Prefix: layout.RootPrefix(layout.CellPrefix(s.prefix, s.room)), Delimiter: "/"}, func(page store.Page) {
		for _, child := range page.Prefixes {
			if number, ok := layout.ParseEpochDir(path.Base(child)); ok {
				folders = append(folders, number)
			}
		}
	})
	slices.Sort(folders)
	return slices.Compact(folders), err
}

func (s Shelf) Look(ctx context.Context, folder uint64) (found []contents.Package, err error) {
	err = s.Ages(ctx, folder, func(p contents.Package, _ time.Time) { found = append(found, p) })
	return found, err
}

func (s Shelf) Ages(ctx context.Context, folder uint64, each func(p contents.Package, put time.Time)) error {
	root := layout.RootPrefix(s.folder(folder))
	return s.list(ctx, store.ListOptions{Prefix: root}, func(page store.Page) {
		for _, object := range page.Objects {
			var level int
			from, to, ok := ltxfmt.ParseFilename(path.Base(object.Key))
			if _, err := fmt.Sscanf(object.Key[len(root):], "%04x/", &level); err != nil || !ok {
				continue
			}
			each(contents.Package{Folder: folder, Level: level, From: uint64(from), To: uint64(to), Bytes: object.Size}, object.Modified)
		}
	})
}

type note struct {
	UpTo     uint64        `json:"up_to"`
	Sum      string        `json:"sum,omitempty"`
	Packages []notePackage `json:"packages"`
}

type notePackage struct {
	Folder uint64 `json:"folder"`
	Level  int    `json:"level"`
	From   uint64 `json:"from"`
	To     uint64 `json:"to"`
	Bytes  int64  `json:"bytes"`
}

func encodeNote(list contents.List) ([]byte, error) {
	file := note{UpTo: list.UpTo, Packages: make([]notePackage, len(list.Packages))}
	if list.Sum != 0 {
		file.Sum = fmt.Sprintf("%016x", list.Sum)
	}
	for i, p := range list.Packages {
		file.Packages[i] = notePackage(p)
	}
	return json.Marshal(file)
}

func decodeNote(body []byte) (contents.List, error) {
	file, err := decode.JSON[note](body, decode.Open)
	if err != nil {
		return contents.List{}, err
	}
	list := contents.List{UpTo: file.UpTo, Packages: make([]contents.Package, len(file.Packages))}
	if file.Sum != "" {
		if list.Sum, err = strconv.ParseUint(file.Sum, 16, 64); err != nil {
			return contents.List{}, fmt.Errorf("the sum: %w", err)
		}
	}
	for i, p := range file.Packages {
		list.Packages[i] = contents.Package(p)
	}
	return list, list.Check()
}

func (s Shelf) Note(ctx context.Context, folder uint64) outcome.Read[contents.List] {
	body, found, err := outcome.Get(store.Lookup(ctx, s.bucket, s.noteKey(folder)))
	if err != nil || !found {
		return outcome.FromLookup(contents.List{}, false, err)
	}
	list, err := decodeNote(body)
	if err != nil {
		return outcome.Failed[contents.List]{Err: fmt.Errorf("the note %s is damaged: %w: %w", s.noteKey(folder), ltxerr.ErrLTXCorrupted, err)}
	}
	return outcome.Found[contents.List]{Value: list}
}

func (s Shelf) PutNote(ctx context.Context, folder uint64, list contents.List) error {
	body, err := encodeNote(list)
	if err != nil {
		return err
	}
	key := s.noteKey(folder)
	switch written := s.bucket.PutConditional(ctx, key, body, nil, store.Condition{IfAbsent: true}).(type) {
	case outcome.Applied:
		return nil
	case outcome.NotApplied:
		return fmt.Errorf("put the note %s: %w", key, written.Err)
	case outcome.Rejected, outcome.Ambiguous:
		there, found, err := outcome.Get(store.Lookup(ctx, s.bucket, key))
		switch {
		case err != nil:
			return fmt.Errorf("put the note %s, and look whether it is there: %w", key, err)
		case !found:
			return fmt.Errorf("put the note %s: %w", key, outcome.WriteErr(written))
		case !bytes.Equal(there, body):
			return fmt.Errorf("put the note %s: %w", key, ErrTaken)
		}
		return nil
	}
	return fmt.Errorf("put the note %s: no answer", key)
}

type Room struct {
	contents.List
	Newest  uint64
	Folders []uint64
	Noted   bool
}

func (s Shelf) Read(ctx context.Context, before uint64) outcome.Read[Room] {
	room, err := s.Last(ctx, before)
	return outcome.FromLookup(room, room.UpTo > 0, err)
}

func (s Shelf) Last(ctx context.Context, before uint64) (Room, error) {
	folders, err := s.Folders(ctx)
	if err != nil {
		return Room{}, err
	}
	if n := len(folders); n > 0 && folders[n-1] >= before {
		if folders[n-1] == before {
			list, mine, err := s.onlyNoted(ctx, before)
			if err != nil {
				return Room{}, err
			}
			if mine {
				room := Room{List: list, Folders: folders[:n-1], Noted: true}
				if last := len(list.Packages); last > 0 {
					room.Newest = list.Packages[last-1].Folder
				}
				return room, nil
			}
		}
		return Room{}, fmt.Errorf("refusing to open %s in folder %d: folder %d is in use", s.room, before, folders[n-1])
	}
	for _, folder := range slices.Backward(folders) {
		list, noted, err := outcome.Get(s.Note(ctx, folder))
		if err != nil {
			return Room{}, err
		}
		list, err = s.beyond(ctx, folder, list)
		if err != nil {
			return Room{}, err
		}
		if noted || list.UpTo > 0 {
			return Room{List: list, Newest: folder, Folders: folders}, nil
		}
	}
	return Room{Folders: folders}, nil
}

func (s Shelf) onlyNoted(ctx context.Context, folder uint64) (contents.List, bool, error) {
	list, noted, err := outcome.Get(s.Note(ctx, folder))
	if err != nil || !noted {
		return contents.List{}, false, err
	}
	_, headed, err := outcome.Get(s.Head(ctx, folder))
	if err != nil || headed {
		return contents.List{}, false, err
	}
	found, err := s.Look(ctx, folder)
	return list, len(found) == 0, err
}

func (s Shelf) Begins(ctx context.Context, folder uint64) (contents.List, error) {
	list, _, err := outcome.Get(s.Note(ctx, folder))
	return list, err
}

func (s Shelf) Folder(ctx context.Context, folder uint64) (contents.List, error) {
	list, err := s.Begins(ctx, folder)
	if err != nil {
		return contents.List{}, err
	}
	return s.beyond(ctx, folder, list)
}

func (s Shelf) beyond(ctx context.Context, folder uint64, list contents.List) (contents.List, error) {
	head, _, err := outcome.Get(s.Head(ctx, folder))
	if err != nil {
		return contents.List{}, err
	}
	found, err := s.Look(ctx, folder)
	if err != nil {
		return contents.List{}, err
	}
	list, err = list.With(found)
	if err != nil {
		return contents.List{}, fmt.Errorf("%s, folder %d: %w: %w", s.room, folder, ltxerr.ErrTxNotAvailable, err)
	}
	if list.UpTo < head.UpTo {
		return contents.List{}, fmt.Errorf("%s, folder %d: %w: its head is save %d, and its packages end at save %d", s.room, folder, ltxerr.ErrTxNotAvailable, head.UpTo, list.UpTo)
	}
	if list.UpTo == head.UpTo && head.Sum != 0 {
		list.Sum = head.Sum
	}
	return list, nil
}

func (s Shelf) Delete(ctx context.Context, packages []contents.Package, notes []uint64) error {
	keys := make([]string, 0, len(packages)+len(notes))
	for _, p := range packages {
		keys = append(keys, s.Key(p))
	}
	for _, folder := range notes {
		keys = append(keys, s.noteKey(folder), s.headKey(folder))
	}
	for some := range slices.Chunk(keys, mostKeys) {
		if err := s.bucket.Delete(ctx, some); err != nil {
			return err
		}
	}
	return nil
}

func Plan(list contents.List) []ltx.FileInfo {
	plan := make([]ltx.FileInfo, len(list.Packages))
	for i, p := range list.Packages {
		plan[i] = ltx.FileInfo{Level: p.Level, MinTXID: ltx.TXID(p.From), MaxTXID: ltx.TXID(p.To), Size: p.Bytes}
	}
	return plan
}

type Files struct {
	shelf Shelf
	list  contents.List
}

func (s Shelf) Files(list contents.List) Files { return Files{s, list} }

func (f Files) Locate(level int, from, to ltx.TXID) (contents.Package, error) {
	for _, p := range f.list.Packages {
		if p.Level == level && p.From == uint64(from) && p.To == uint64(to) {
			return p, nil
		}
	}
	return contents.Package{}, fmt.Errorf("no package %d to %d of level %d in the room's list: %w", from, to, level, ltxerr.ErrLTXMissing)
}

func (f Files) OpenLTXFile(ctx context.Context, level int, from, to ltx.TXID) ([]byte, error) {
	p, err := f.Locate(level, from, to)
	if err != nil {
		return nil, err
	}
	body, _, err := f.shelf.bucket.Get(ctx, f.shelf.Key(p))
	return body, err
}

func (f Files) ReadRange(ctx context.Context, level int, from, to ltx.TXID, offset, length uint64) ([]byte, error) {
	p, err := f.Locate(level, from, to)
	if err != nil {
		return nil, err
	}
	return f.shelf.bucket.GetRange(ctx, f.shelf.Key(p), offset, length)
}

const window = 4 << 20

func (s Shelf) Reader(ctx context.Context, p contents.Package) io.Reader {
	return &reader{ctx: ctx, shelf: s, from: p}
}

type reader struct {
	ctx    context.Context
	shelf  Shelf
	from   contents.Package
	offset int64
	left   []byte
}

func (r *reader) Read(into []byte) (int, error) {
	if len(r.left) == 0 {
		if r.offset >= r.from.Bytes {
			return 0, io.EOF
		}
		part, err := r.shelf.bucket.GetRange(r.ctx, r.shelf.Key(r.from), uint64(r.offset), uint64(min(window, r.from.Bytes-r.offset)))
		if err != nil {
			return 0, err
		}
		if len(part) == 0 {
			return 0, io.ErrUnexpectedEOF
		}
		r.left, r.offset = part, r.offset+int64(len(part))
	}
	n := copy(into, r.left)
	r.left = r.left[n:]
	return n, nil
}
