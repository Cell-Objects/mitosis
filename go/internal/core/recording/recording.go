package recording

import (
	"compress/gzip"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/core"
	"github.com/Cell-Objects/mitosis-go/go/internal/core/stepcodec"
	"github.com/Cell-Objects/mitosis-go/go/internal/logline"
)

const Version = 3

const (
	suffix        = ".trace.gz"
	chunkBytes    = 64 << 10
	flushEvery    = 100 * time.Millisecond
	waitingChunks = 256
	closeWait     = 250 * time.Millisecond
)

var ErrFull = errors.New("the folder of recordings is full")

type Options struct {
	Dir       string
	MaxBytes  int64
	Node      string
	Config    core.Config
	Dedicated bool
	Log       *slog.Logger
}

type Recorder struct {
	log    *slog.Logger
	path   string
	text   strings.Builder
	steps  uint64
	chunks chan chunk
	done   chan struct{}
	ended  bool
}

type chunk struct {
	text  string
	steps uint64
	end   bool
	now   bool
}

func Start(opts Options) (*Recorder, error) {
	if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
		return nil, err
	}
	used, err := usedBytes(opts.Dir)
	if err != nil {
		return nil, err
	}
	if used >= opts.MaxBytes {
		return nil, fmt.Errorf("%w: %s holds %d bytes, and %d are allowed", ErrFull, opts.Dir, used, opts.MaxBytes)
	}
	file, err := os.CreateTemp(opts.Dir, "core-*"+suffix)
	if err != nil {
		return nil, err
	}
	r := &Recorder{log: opts.Log, path: file.Name(), chunks: make(chan chunk, waitingChunks), done: make(chan struct{})}
	r.line("TRACE " + strconv.Itoa(Version) + " node")
	r.line("NODE " + strconv.Quote(opts.Node))
	r.line("CONFIG " + stepcodec.Text(opts.Config))
	if opts.Dedicated {
		r.line("DEDICATED")
	}
	r.send(chunk{})
	go r.write(file, opts.MaxBytes-used)
	opts.Log.Info("recording what the core is told and what it answers", "event", "core_recording_started",
		"path", r.path, "max_bytes", opts.MaxBytes-used)
	return r, nil
}

func usedBytes(dir string) (int64, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*"+suffix))
	if err != nil {
		return 0, err
	}
	var used int64
	for _, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			return 0, err
		}
		used += info.Size()
	}
	return used, nil
}

func (r *Recorder) Path() string { return r.path }

func (r *Recorder) Event(event core.Event, wallMs uint64) {
	if r.ended {
		return
	}
	r.steps++
	r.line("W " + strconv.FormatUint(wallMs, 10))
	r.line("E " + stepcodec.Event(event))
}

func (r *Recorder) Effects(effects []core.Effect) {
	if r.ended {
		return
	}
	halts := false
	for _, effect := range effects {
		r.line("F " + stepcodec.Effect(effect))
		_, halt := effect.(core.EffectHalt)
		halts = halts || halt
	}
	r.line(".")
	if halts || r.text.Len() >= chunkBytes || len(r.chunks) == 0 {
		r.send(chunk{now: halts})
	}
}

func (r *Recorder) Panicked(reason any) {
	if r.ended {
		return
	}
	r.line("PANIC " + strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(fmt.Sprint(reason)))
	r.send(chunk{end: true})
	r.finish()
}

func (r *Recorder) Close() {
	if r.ended {
		return
	}
	r.send(chunk{})
	r.finish()
}

func (r *Recorder) finish() {
	if !r.ended {
		r.ended = true
		close(r.chunks)
	}
	select {
	case <-r.done:
	case <-time.After(closeWait):
		r.log.Warn("the disk did not take the end of the core's recording in time", "event", "core_recording_cut", "path", r.path)
	}
}

func (r *Recorder) line(text string) {
	r.text.WriteString(text)
	r.text.WriteByte('\n')
}

func (r *Recorder) send(next chunk) {
	if r.text.Len() == 0 {
		return
	}
	select {
	case <-r.done:
		r.ended = true
		return
	default:
	}
	next.text, next.steps = r.text.String(), r.steps
	select {
	case r.chunks <- next:
		r.text.Reset()
	default:
		r.ended = true
		close(r.chunks)
		r.log.Warn("the disk is too slow for the core's recording, which ends here", "event", "core_recording_ended",
			"path", r.path, "steps", r.steps)
	}
}

func (r *Recorder) write(file *os.File, limit int64) {
	defer close(r.done)
	counted := &countingFile{file: file}
	zipped := gzip.NewWriter(counted)
	var steps uint64
	ended := false
	err := func() error {
		flush := time.NewTicker(flushEvery)
		defer flush.Stop()
		dirty := false
		for {
			select {
			case next, more := <-r.chunks:
				if !more {
					return nil
				}
				if _, err := zipped.Write([]byte(next.text)); err != nil {
					return err
				}
				steps, ended, dirty = next.steps, next.end, true
				if next.now {
					if err := zipped.Flush(); err != nil {
						return err
					}
				}
				if counted.bytes >= limit {
					r.log.Info("the core's recording is as long as it may be, and ends here", "event", "core_recording_ended",
						"path", r.path, "steps", steps)
					return nil
				}
			case <-flush.C:
				if dirty {
					if err := zipped.Flush(); err != nil {
						return err
					}
					dirty = false
				}
			}
		}
	}()
	if err == nil && !ended {
		_, err = fmt.Fprintf(zipped, "END %d\n", steps)
	}
	if err := errors.Join(err, zipped.Close(), file.Close()); err != nil {
		r.log.Warn("the core's recording ends: the disk refused it", "event", "core_recording_ended", "path", r.path, logline.Error(err))
	}
}

type countingFile struct {
	file  *os.File
	bytes int64
}

func (c *countingFile) Write(p []byte) (int, error) {
	n, err := c.file.Write(p)
	c.bytes += int64(n)
	return n, err
}

func (r *Recorder) Watch(event core.Event, wallMs uint64, step func() []core.Effect) []core.Effect {
	if r == nil {
		return step()
	}
	r.Event(event, wallMs)
	whole := false
	defer func() {
		if !whole {
			reason := recover()
			r.Panicked(reason)
			panic(reason)
		}
	}()
	effects := step()
	whole = true
	r.Effects(effects)
	return effects
}
