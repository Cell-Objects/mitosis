package bundle

import (
	"encoding/binary"
	"errors"
	"math"
	"unicode/utf8"
)

const magic = "CLB1"

const rowFixed = 32

func malformed(what string) error { return errors.New("bundle: " + what) }

var ErrOtherVersion = malformed("bad magic")

type Row struct {
	Cell                         string
	CellEpoch, TXID, Offset, Len uint64
}

type Entry struct {
	Cell            string
	CellEpoch, TXID uint64
	Bytes           []byte
}

func Encode(entries []Entry) ([]byte, error) {
	var out, footer []byte
	for _, entry := range entries {
		if len(entry.Cell) > math.MaxUint16 {
			return nil, malformed("cell name too long")
		}
		footer = binary.LittleEndian.AppendUint16(footer, uint16(len(entry.Cell)))
		footer = append(footer, entry.Cell...)
		for _, value := range [4]uint64{entry.CellEpoch, entry.TXID, uint64(len(out)), uint64(len(entry.Bytes))} {
			footer = binary.LittleEndian.AppendUint64(footer, value)
		}
		out = append(out, entry.Bytes...)
	}
	if uint64(len(footer)) > math.MaxUint32 {
		return nil, malformed("footer too large")
	}
	size := uint32(len(footer))
	out = append(out, footer...)
	out = binary.LittleEndian.AppendUint32(out, size)
	return append(out, magic...), nil
}

func split(object []byte) (data, footer []byte, err error) {
	if len(object) < 8 {
		return nil, nil, malformed("shorter than its trailer")
	}
	rest, tail := object[:len(object)-8], object[len(object)-8:]
	if string(tail[4:]) != magic {
		if string(tail[4:7]) == magic[:3] && '0' <= tail[7] && tail[7] <= '9' {
			return nil, nil, ErrOtherVersion
		}
		return nil, nil, malformed("bad magic")
	}
	size := uint64(binary.LittleEndian.Uint32(tail))
	if uint64(len(rest)) < size {
		return nil, nil, malformed("footer overruns the object")
	}
	at := uint64(len(rest)) - size
	return rest[:at], rest[at:], nil
}

func DecodeRows(object []byte) ([]Row, error) {
	_, footer, err := split(object)
	if err != nil {
		return nil, err
	}
	var rows []Row
	for len(footer) > 0 {
		if len(footer) < 2 {
			return nil, malformed("truncated row")
		}
		size := int(binary.LittleEndian.Uint16(footer))
		footer = footer[2:]
		if len(footer) < size+rowFixed {
			return nil, malformed("truncated row")
		}
		cell := footer[:size]
		if !utf8.Valid(cell) {
			return nil, malformed("cell name not utf-8")
		}
		footer = footer[size:]
		rows = append(rows, Row{
			Cell:      string(cell),
			CellEpoch: binary.LittleEndian.Uint64(footer[0:]),
			TXID:      binary.LittleEndian.Uint64(footer[8:]),
			Offset:    binary.LittleEndian.Uint64(footer[16:]),
			Len:       binary.LittleEndian.Uint64(footer[24:]),
		})
		footer = footer[rowFixed:]
	}
	return rows, nil
}

func NamesAll(object []byte, rows []Row) error {
	data, _, err := split(object)
	if err != nil {
		return err
	}
	next := uint64(0)
	for _, row := range rows {
		if row.Offset != next {
			return malformed("its list has a gap")
		}
		next += row.Len
	}
	if next != uint64(len(data)) {
		return malformed("its list does not name all of its data")
	}
	return nil
}

func Slice(object []byte, row Row) ([]byte, error) {
	data, _, err := split(object)
	if err != nil {
		return nil, err
	}
	end := row.Offset + row.Len
	if end < row.Offset {
		return nil, malformed("row overflows")
	}
	if end > uint64(len(data)) {
		return nil, malformed("row overruns the data section")
	}
	return data[row.Offset:end:end], nil
}
