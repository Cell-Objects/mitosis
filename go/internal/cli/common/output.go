package common

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/shown"
)

type Record interface {
	Lines() []string
	JSON() any
}

type Clean string

func Indented(text, indent string) Clean {
	return Clean(strings.Join(eachShown(strings.Split(text, "\n")), "\n"+indent))
}

func eachShown(texts []string) []string {
	texts = slices.Clone(texts)
	for i, text := range texts {
		texts[i] = shown.Line(text)
	}
	return texts
}

type Resumable interface {
	Record
	Cursor() string
}

type Format int

const (
	Text Format = iota
	JSON
)

type Output struct {
	env    *Env
	data   *bufio.Writer
	format Format
	closed bool
}

func NewOutput(env *Env, format Format) *Output {
	return &Output{env: env, data: bufio.NewWriterSize(env.Stdout, 8*1024), format: format}
}

func (o *Output) Closed() bool { return o.closed }

func (o *Output) settle(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, syscall.EPIPE) || errors.Is(err, io.ErrClosedPipe):
		o.closed = true
		return nil
	default:
		return fmt.Errorf("write to stdout: %w", oserror.Rust(err))
	}
}

func (o *Output) write(text string) error {
	if o.closed {
		return nil
	}
	_, err := o.data.WriteString(text)
	return o.settle(err)
}

func (o *Output) Row(record Record) error {
	if o.closed {
		return nil
	}
	if o.format == Text {
		return o.write(strings.Join(eachShown(record.Lines()), "\n") + "\n")
	}
	var line bytes.Buffer
	encoder := json.NewEncoder(&line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(record.JSON()); err != nil {
		return err
	}
	return o.write(line.String())
}

func (o *Output) Bytes(payload []byte) error {
	return o.Stream(bytes.NewReader(payload), uint64(len(payload)))
}

func (o *Output) Stream(body io.Reader, length uint64) error {
	chunk, arrived := make([]byte, 64*1024), uint64(0)
	for !o.closed {
		n, err := body.Read(chunk)
		arrived += uint64(n)
		if n > 0 {
			_, written := o.data.Write(chunk[:n])
			if written := o.settle(written); written != nil {
				return written
			}
		}
		if outcome.Ended(err) {
			if o.closed || arrived == length {
				break
			}
			err = fmt.Errorf("the object has %d bytes and %d arrived", length, arrived)
		}
		if err != nil {
			_ = o.Finish()
			return err
		}
	}
	return o.Finish()
}

func (o *Output) Line(format string, args ...any) error {
	if err := o.write(fmt.Sprintf(format, args...) + "\n"); err != nil {
		return err
	}
	return o.Finish()
}

func (o *Output) Help(text string) error {
	if err := o.write(text + "\n"); err != nil {
		return err
	}
	return o.Finish()
}

func (o *Output) Header(line string) error {
	if o.format == JSON {
		return nil
	}
	return o.write(shown.Line(line) + "\n")
}

func (o *Output) Finish() error {
	if o.closed {
		return nil
	}
	return o.settle(o.data.Flush())
}

func Align(columns []string, rows [][]string) (header, rule string, lines []string) {
	columns = eachShown(columns)
	rows = slices.Clone(rows)
	for i, row := range rows {
		rows[i] = eachShown(row)
	}
	widths := make([]int, len(columns))
	rules := make([]string, len(columns))
	for i, column := range columns {
		widths[i] = utf8.RuneCountInString(column)
		for _, row := range rows {
			if i < len(row) {
				widths[i] = max(widths[i], utf8.RuneCountInString(row[i]))
			}
		}
		rules[i] = strings.Repeat("-", widths[i])
	}
	line := func(cells []string) string {
		var out strings.Builder
		for i, cell := range cells {
			if i == len(widths) {
				break
			}
			if i > 0 {
				out.WriteString("  ")
			}
			out.WriteString(cell)
			out.WriteString(strings.Repeat(" ", widths[i]-utf8.RuneCountInString(cell)))
		}
		return strings.TrimRightFunc(out.String(), unicode.IsSpace)
	}
	lines = make([]string, len(rows))
	for i, row := range rows {
		lines[i] = line(row)
	}
	return line(columns), strings.TrimRight(strings.Join(rules, "  "), " "), lines
}
