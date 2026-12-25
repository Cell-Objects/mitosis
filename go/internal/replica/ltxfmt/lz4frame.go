package ltxfmt

import (
	"encoding/binary"
	"math/bits"
)

func appendLZ4Frame(dst, src []byte) []byte {
	descriptor := [2]byte{
		1<<6 | 1<<5 | 1<<2,
		4 << 4,
	}
	dst = binary.LittleEndian.AppendUint32(dst, 0x184D2204)
	dst = append(dst, descriptor[0], descriptor[1], byte(xxh32(descriptor[:])>>8))

	sizeAt := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = appendLZ4Block(dst, src)
	size := uint32(len(dst) - sizeAt - 4)
	if int(size) >= len(src) {
		dst = append(dst[:sizeAt+4], src...)
		size = uint32(len(src)) | 1<<31
	}
	binary.LittleEndian.PutUint32(dst[sizeAt:], size)

	dst = append(dst, 0, 0, 0, 0)
	return binary.LittleEndian.AppendUint32(dst, xxh32(src))
}

const (
	minMatch    = 4
	matchLimit  = 12
	literalTail = 6
	maxDistance = 1<<16 - 1
)

func appendLZ4Block(dst, src []byte) []byte {
	if len(src) < matchLimit+1 {
		return appendLastLiterals(dst, src)
	}
	var table [4096]uint32
	hash := func(at int) uint64 {
		return (binary.LittleEndian.Uint64(src[at:]) << 24 * 889523592379) >> 48 >> 4
	}
	lastMatch := len(src) - matchLimit
	literals := 0
	at := 1
	for {
		var candidate int
		next := at
		for tries := 1 << 5; ; tries++ {
			at = next
			next += tries >> 5
			if at > lastMatch {
				return appendLastLiterals(dst, src[literals:])
			}
			h := hash(at)
			candidate = int(table[h])
			table[h] = uint32(at)
			if at-candidate <= maxDistance &&
				binary.LittleEndian.Uint32(src[candidate:]) == binary.LittleEndian.Uint32(src[at:]) {
				break
			}
		}
		for candidate > 0 && at > literals && src[at-1] == src[candidate-1] {
			at--
			candidate--
		}
		offset := at - candidate
		run := src[literals:at]
		at += minMatch
		matched := countEqual(src[at:len(src)-literalTail], src[candidate+minMatch:])
		at += matched
		table[hash(at-2)] = uint32(at - 2)

		dst = append(dst, byte(min(len(run), 15)<<4|min(matched, 15)))
		dst = appendLength(dst, len(run))
		dst = append(dst, run...)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(offset))
		dst = appendLength(dst, matched)
		literals = at
	}
}

func appendLastLiterals(dst, run []byte) []byte {
	dst = append(dst, byte(min(len(run), 15)<<4))
	dst = appendLength(dst, len(run))
	return append(dst, run...)
}

func appendLength(dst []byte, n int) []byte {
	if n < 15 {
		return dst
	}
	for n -= 15; n >= 255; n -= 255 {
		dst = append(dst, 255)
	}
	return append(dst, byte(n))
}

func countEqual(a, b []byte) int {
	n := 0
	for n+8 <= len(a) && n+8 <= len(b) {
		if diff := binary.LittleEndian.Uint64(a[n:]) ^ binary.LittleEndian.Uint64(b[n:]); diff != 0 {
			return n + bits.TrailingZeros64(diff)/8
		}
		n += 8
	}
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

func xxh32(b []byte) uint32 {
	const (
		p1 uint32 = 2654435761
		p2 uint32 = 2246822519
		p3 uint32 = 3266489917
		p4 uint32 = 668265263
		p5 uint32 = 374761393
	)
	size := uint32(len(b))
	sum := p5
	if len(b) >= 16 {
		one, two := p1, p2
		v := [4]uint32{one + two, two, 0, -one}
		for ; len(b) >= 16; b = b[16:] {
			for i := range v {
				v[i] = bits.RotateLeft32(v[i]+binary.LittleEndian.Uint32(b[4*i:])*p2, 13) * p1
			}
		}
		sum = bits.RotateLeft32(v[0], 1) + bits.RotateLeft32(v[1], 7) +
			bits.RotateLeft32(v[2], 12) + bits.RotateLeft32(v[3], 18)
	}
	sum += size
	for ; len(b) >= 4; b = b[4:] {
		sum = bits.RotateLeft32(sum+binary.LittleEndian.Uint32(b)*p3, 17) * p4
	}
	for _, c := range b {
		sum = bits.RotateLeft32(sum+uint32(c)*p5, 11) * p1
	}
	sum = (sum ^ sum>>15) * p2
	sum = (sum ^ sum>>13) * p3
	return sum ^ sum>>16
}
