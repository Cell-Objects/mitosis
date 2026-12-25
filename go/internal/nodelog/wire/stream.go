package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	policyoutcome "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const StreamFrameCap = 64 * 1024 * 1024

func frameLen(header []byte) (int, error) {
	size := binary.LittleEndian.Uint32(header)
	if size > StreamFrameCap {
		return 0, fmt.Errorf("stream frame of %d bytes exceeds the cap", size)
	}
	return int(size), nil
}

func ReadFrame(r io.Reader) ([]byte, error) {
	var header [4]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	size, err := frameLen(header[:])
	if err != nil {
		return nil, err
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		if policyoutcome.Ended(err) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return payload, nil
}

func WriteFrame(w io.Writer, payload []byte) error {
	if uint64(len(payload)) > math.MaxUint32 {
		return errors.New("stream frame length does not fit its prefix")
	}
	var header [4]byte
	binary.LittleEndian.PutUint32(header[:], uint32(len(payload)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func TakeBufferedFrame(buf []byte) (frame, rest []byte, ok bool, err error) {
	if len(buf) < 4 {
		return nil, buf, false, nil
	}
	size, err := frameLen(buf)
	if err != nil {
		return nil, buf, false, err
	}
	if len(buf) < 4+size {
		return nil, buf, false, nil
	}
	return buf[4 : 4+size : 4+size], buf[4+size:], true, nil
}
