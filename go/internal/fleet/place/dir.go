package place

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/decode"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const keptRuns = 64

type Dir struct {
	data, node string
	stamp      stamp
	runs       []numbered
	keep       Run
	begun      Run
	start      uint64
	drawn      bool
	disowned   []Disowned
}

type Disowned struct {
	Place ID
	Why   string
	Aside string
}

type stamp struct {
	Node    string `json:"node"`
	Place   ID     `json:"place"`
	Lasting string `json:"lasting"`
	Inode   uint64 `json:"inode,omitempty"`
	BirthNs int64  `json:"birth_ns,omitempty"`
}

const noCheck = "none"

func Open(data, node string) (*Dir, error) {
	d := &Dir{data: data, node: node}
	path := filepath.Join(data, idFile)
	body, found, err := outcome.Get(outcome.File(readSmall(path, fileLimit)))
	if err != nil {
		return nil, fmt.Errorf("the place id %s cannot be read: %w; repair it. Removing it makes this directory a new "+
			"place, and the log fragments it holds for other nodes are then not found by them", path, err)
	}
	if !found {
		damaged, err := exists(filepath.Join(data, runsFile))
		if err != nil {
			return nil, fmt.Errorf("the place's list of runs cannot be read: %w", err)
		}
		if damaged {
			return nil, fmt.Errorf("the data directory %s has a list of runs (%s) and no place id (%s), which is written "+
				"first and never removed: it is damaged. Restore %s, or move %s, %s and %s away to start as a new place",
				data, runsFile, idFile, idFile, runsFile, fragmentsDir, idFile)
		}
		return d, d.draw()
	}
	d.stamp, err = decode.JSON[stamp](bytes.TrimSpace(body), decode.Open)
	if err == nil && d.stamp.Place.IsZero() {
		err = errors.New("it names no place")
	}
	if err != nil {
		return nil, fmt.Errorf("the place id %s does not decode: %w; repair it. Removing it makes this directory a new "+
			"place, and the log fragments it holds for other nodes are then not found by them", path, err)
	}
	if d.stamp.Node != node {
		return d, d.disown(fmt.Sprintf("the place was drawn under the name %q, and the node runs as %q now: "+
			"another name on the same directory is another place", d.stamp.Node, node))
	}
	if why, copied, err := d.copied(path); err != nil {
		return nil, err
	} else if copied {
		return d, d.disown(why)
	}
	if d.runs, err = readRuns(filepath.Join(data, runsFile)); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *Dir) copied(path string) (why string, copied bool, err error) {
	if d.stamp.Lasting == noCheck {
		return "", false, nil
	}
	now, err := identify(path)
	if err != nil {
		return "", false, fmt.Errorf("the place id %s cannot be examined: %w", path, err)
	}
	if now.lasting == "" {
		return "", false, nil
	}
	if now.inode == d.stamp.Inode && now.birthNs == d.stamp.BirthNs {
		return "", false, nil
	}
	return fmt.Sprintf("the file %s is not the one written for this place (inode %d created at %d ns then, inode %d created at %d "+
		"ns now, on %s): the directory is a copy or a restore", idFile, d.stamp.Inode, d.stamp.BirthNs, now.inode, now.birthNs,
		now.lasting), true, nil
}

func (d *Dir) Place() ID { return d.stamp.Place }

func (d *Dir) Drawn() bool { return d.drawn }

func (d *Dir) Disowned() []Disowned { return slices.Clone(d.disowned) }

func (d *Dir) Path() string { return d.data }

type Lease struct {
	Place ID
	Run   Run
	Seen  uint64
}

type numbered struct {
	start uint64
	run   Run
}

func (d *Dir) Settle(lease Lease) error {
	if top := d.topStart(); lease.Seen > top {
		return d.disown(fmt.Sprintf("the fleet's records name start %d of this place, and this directory recorded starts "+
			"up to %d: it is an old copy (a restore)", lease.Seen, top))
	}
	if lease.Place != d.Place() || lease.Run.IsZero() {
		return nil
	}
	if !slices.ContainsFunc(d.runs, func(n numbered) bool { return n.run == lease.Run }) {
		return d.disown(fmt.Sprintf("the lease of this place names the run %s, which this directory never recorded: "+
			"it is older than the last run that held the lease (a copy, or a restore)", lease.Run))
	}
	d.keep = lease.Run
	return nil
}

func (d *Dir) Begin(run Run) error {
	if run.IsZero() {
		return errors.New("no run to record")
	}
	if !d.begun.IsZero() {
		return fmt.Errorf("the run %s is recorded already", d.begun)
	}
	start := d.topStart() + 1
	runs := append(slices.Clone(d.runs), numbered{start: start, run: run})
	for len(runs) > keptRuns {
		at := 0
		if runs[0].run == d.keep {
			at = 1
		}
		runs = slices.Delete(runs, at, at+1)
	}
	if err := writeFile(d.data, runsFile, func(string) ([]byte, error) { return formatRuns(runs), nil }); err != nil {
		return fmt.Errorf("the run %s cannot be recorded in %s: %w", run, filepath.Join(d.data, runsFile), err)
	}
	d.runs, d.begun, d.start = runs, run, start
	return nil
}

func (d *Dir) Runs() []Run {
	out := make([]Run, len(d.runs))
	for at, n := range d.runs {
		out[at] = n.run
	}
	return out
}

func (d *Dir) Former(run Run) bool {
	if d.begun.IsZero() || run.IsZero() {
		return false
	}
	at := slices.IndexFunc(d.runs, func(n numbered) bool { return n.run == run })
	return at >= 0 && d.runs[at].start < d.start
}

func (d *Dir) Start() uint64 { return d.start }

func (d *Dir) topStart() uint64 {
	var top uint64
	for _, n := range d.runs {
		top = max(top, n.start)
	}
	return top
}

func (d *Dir) Superseded() (bool, error) {
	if d.begun.IsZero() {
		return false, nil
	}
	runs, err := readRuns(filepath.Join(d.data, runsFile))
	if err != nil {
		return false, err
	}
	at := slices.IndexFunc(runs, func(n numbered) bool { return n.run == d.begun })
	return at < 0 || at < len(runs)-1, nil
}

func (d *Dir) draw() error {
	id, err := NewID(rand.Reader)
	if err != nil {
		return err
	}
	fresh := stamp{Node: d.node, Place: id}
	err = writeFile(d.data, idFile, func(temporary string) ([]byte, error) {
		file, err := identify(temporary)
		if err != nil {
			return nil, err
		}
		fresh.Lasting = noCheck
		if file.lasting != "" {
			fresh.Lasting, fresh.Inode, fresh.BirthNs = file.lasting, file.inode, file.birthNs
		}
		body, err := json.Marshal(fresh)
		return append(body, '\n'), err
	})
	if err != nil {
		return fmt.Errorf("the place id cannot be written to %s: %w", filepath.Join(d.data, idFile), err)
	}
	d.stamp, d.runs, d.keep, d.drawn = fresh, nil, Run{}, true
	return nil
}

func (d *Dir) disown(why string) error {
	old := d.stamp.Place
	gone := Disowned{Place: old, Why: why}
	fragments := filepath.Join(d.data, fragmentsDir)
	moved, err := d.moveAside(fragments, filepath.Join(d.data, asidePrefix+old.String()), "fragments")
	if err != nil {
		return err
	}
	if moved {
		gone.Aside = asidePrefix + old.String()
	}
	if _, err := d.moveAside(filepath.Join(d.data, runsFile), filepath.Join(d.data, runsFile+"."+old.String()), "runs"); err != nil {
		return err
	}
	if _, err := d.moveAside(filepath.Join(d.data, idFile), filepath.Join(d.data, idFile+"."+old.String()), "place-id"); err != nil {
		return err
	}
	if err := cut("disown sync"); err != nil {
		return err
	}
	if err := syncDir(d.data); err != nil {
		return err
	}
	d.disowned = append(d.disowned, gone)
	return d.draw()
}

func (d *Dir) moveAside(from, to, what string) (moved bool, err error) {
	there, err := exists(from)
	if err != nil || !there {
		return false, err
	}
	if taken, err := exists(to); err != nil || taken {
		if err == nil {
			err = fmt.Errorf("%s is there already", to)
		}
		return false, fmt.Errorf("the %s of the old place cannot be set aside: %w", what, err)
	}
	if err := cut("disown " + what); err != nil {
		return false, err
	}
	if err := os.Rename(from, to); err != nil {
		return false, fmt.Errorf("the %s of the old place cannot be set aside: %w", what, err)
	}
	return true, nil
}

func readRuns(path string) ([]numbered, error) {
	body, found, err := outcome.Get(outcome.File(readSmall(path, runsLimit)))
	if err != nil || !found {
		if err != nil {
			err = fmt.Errorf("the place's list of runs %s cannot be read: %w", path, err)
		}
		return nil, err
	}
	var runs []numbered
	for line := range strings.Lines(string(body)) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var entry numbered
		text := line
		if number, rest, ok := strings.Cut(line, " "); ok {
			start, err := strconv.ParseUint(number, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("the place's list of runs %s does not decode (%q): %w", path, line, err)
			}
			entry.start, text = start, rest
		}
		run, err := ParseRun(text)
		if err != nil {
			return nil, fmt.Errorf("the place's list of runs %s does not decode (%q): %w", path, line, err)
		}
		entry.run = run
		runs = append(runs, entry)
	}
	return runs, nil
}

func formatRuns(runs []numbered) []byte {
	var text strings.Builder
	for _, n := range runs {
		text.WriteString(strconv.FormatUint(n.start, 10))
		text.WriteByte(' ')
		text.WriteString(n.run.String())
		text.WriteByte('\n')
	}
	return []byte(text.String())
}
