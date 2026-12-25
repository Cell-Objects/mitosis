package contents

import (
	"cmp"
	"fmt"
	"slices"
)

type Package struct {
	Folder   uint64
	Level    int
	From, To uint64
	Bytes    int64
}

type List struct {
	Packages []Package
	UpTo     uint64
	Sum      uint64
}

type Missing struct {
	Save uint64
	Next uint64
}

func (m Missing) Error() string {
	return fmt.Sprintf("save %d is missing, and the packages go on at save %d", m.Save, m.Next)
}

func (l List) With(found []Package) (List, error) {
	all := slices.Concat(l.Packages, found)
	slices.SortFunc(all, func(a, b Package) int { return cmp.Compare(a.From, b.From) })
	var room List
	for {
		var next Package
		for len(all) > 0 && all[0].From <= room.UpTo+1 {
			if further(all[0], next) {
				next = all[0]
			}
			all = all[1:]
		}
		if next.To <= room.UpTo {
			break
		}
		room.Packages, room.UpTo = append(room.Packages, next), next.To
	}
	if len(all) > 0 {
		return List{}, Missing{Save: room.UpTo + 1, Next: all[0].From}
	}
	if room.UpTo == l.UpTo {
		room.Sum = l.Sum
	}
	return room, nil
}

func (l List) Check() error {
	reached := uint64(0)
	for _, p := range l.Packages {
		if p.From > reached+1 {
			return Missing{Save: reached + 1, Next: p.From}
		}
		if p.From == 0 || p.To <= reached {
			return fmt.Errorf("the package of saves %d to %d adds nothing to a room up to save %d", p.From, p.To, reached)
		}
		reached = p.To
	}
	if reached != l.UpTo {
		return fmt.Errorf("the packages reach save %d, and not %d", reached, l.UpTo)
	}
	return nil
}

func (l List) Unneeded(mine uint64, there []Package) []Package {
	needed := make(map[Package]bool, len(l.Packages))
	for _, p := range l.Packages {
		needed[p] = true
	}
	var unneeded []Package
	for _, p := range there {
		justPut := p.Folder == mine && p.To > l.UpTo
		if !needed[p] && p.Folder <= mine && !justPut {
			unneeded = append(unneeded, p)
		}
	}
	return unneeded
}

type Limits struct {
	Folders   int
	Packages  int
	SmallRoom int64
}

var Usual = Limits{Folders: 20, Packages: 32, SmallRoom: 1 << 20}

func (l List) Due(limits Limits) (from int, ok bool) {
	if len(l.Packages) < 2 {
		return 0, false
	}
	var changes int64
	folders := map[uint64]bool{}
	for _, p := range l.Packages[1:] {
		changes += p.Bytes
		folders[p.Folder] = true
	}
	if changes > max(l.Packages[0].Bytes, limits.SmallRoom) || len(folders) > limits.Folders {
		return 0, true
	}
	if len(l.Packages) <= limits.Packages {
		return 0, false
	}
	from = len(l.Packages) - 1
	behind := l.Packages[from].Bytes
	for from > 1 && (l.Packages[from-1].Bytes <= 2*behind || from > limits.Packages/2) {
		from--
		behind += l.Packages[from].Bytes
	}
	return from, len(l.Packages)-from > 1
}

func further(a, b Package) bool {
	return cmp.Or(cmp.Compare(a.To, b.To), cmp.Compare(a.Level, b.Level), cmp.Compare(a.Folder, b.Folder), cmp.Compare(b.From, a.From), cmp.Compare(a.Bytes, b.Bytes)) > 0
}
