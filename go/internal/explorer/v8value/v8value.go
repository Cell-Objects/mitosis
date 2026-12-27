package v8value

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
	"unicode/utf8"
)

const stubTag = 0x02

const (
	mostBigInt = 1 << 10
	shownBytes = 64
)

var (
	errUnknown = errors.New("not a value that V8 stored")
	errCut     = errors.New("long enough")
)

func Text(stored []byte, most int) (text string, cut, ok bool) {
	d := decoder{in: stored, most: most, buffers: map[uint32][]byte{}}
	stubs := len(stored) > 0 && stored[0] == stubTag
	if stubs {
		d.in, d.out = stored[1:], []byte("/* with stubs */ ")
	}
	err := d.header()
	if err == nil && stubs {
		err = d.enterPair()
	}
	if err == nil {
		err = d.value()
	}
	if err == nil && len(d.out) > most {
		err = errCut
	}
	switch {
	case errors.Is(err, errCut):
		return whole(d.out, most), true, true
	case err != nil:
		return "", false, false
	}
	return string(d.out), false, true
}

func whole(text []byte, most int) string {
	most = min(most, len(text))
	for most > 0 && most < len(text) && !utf8.RuneStart(text[most]) {
		most--
	}
	return string(text[:most])
}

type decoder struct {
	in      []byte
	out     []byte
	most    int
	next    uint32
	buffers map[uint32][]byte
}

func (d *decoder) header() error {
	version, n := uint64(0), 0
	if len(d.in) > 0 && d.in[0] == 0xff {
		version, n = binary.Uvarint(d.in[1:])
	}
	if n <= 0 || version < 14 || version > 16 {
		return errUnknown
	}
	d.in = d.in[1+n:]
	return nil
}

func (d *decoder) write(text string) error {
	d.out = append(d.out, text...)
	if len(d.out) > d.most {
		return errCut
	}
	return nil
}

func (d *decoder) peek() (byte, error) {
	for len(d.in) > 0 && d.in[0] == 0 {
		d.in = d.in[1:]
	}
	if len(d.in) == 0 {
		return 0, errUnknown
	}
	return d.in[0], nil
}

func (d *decoder) tag() (byte, error) {
	tag, err := d.peek()
	if err == nil {
		d.in = d.in[1:]
	}
	return tag, err
}

func (d *decoder) number() (uint64, error) {
	value, n := binary.Uvarint(d.in)
	if n <= 0 {
		return 0, errUnknown
	}
	d.in = d.in[n:]
	return value, nil
}

func (d *decoder) uint32() (uint32, error) {
	value, err := d.number()
	if value > math.MaxUint32 {
		return 0, errUnknown
	}
	return uint32(value), err
}

func (d *decoder) bytes(size uint64) ([]byte, error) {
	if size > uint64(len(d.in)) {
		return nil, errUnknown
	}
	body := d.in[:size]
	d.in = d.in[size:]
	return body, nil
}

func (d *decoder) double() (float64, error) {
	body, err := d.bytes(8)
	if err != nil {
		return 0, err
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(body)), nil
}

func (d *decoder) enterPair() error {
	tag, err := d.tag()
	if err != nil {
		return err
	}
	if length, err := d.uint32(); err != nil || tag != 'A' || length != 2 {
		return errUnknown
	}
	d.begin()
	return nil
}

func (d *decoder) begin() uint32 {
	d.next++
	return d.next - 1
}

func (d *decoder) value() error {
	tag, err := d.tag()
	for err == nil && tag == '?' {
		if _, err = d.uint32(); err == nil {
			tag, err = d.tag()
		}
	}
	if err != nil {
		return err
	}
	switch tag {
	case '_':
		return d.write("undefined")
	case '0':
		return d.write("null")
	case 'T':
		return d.write("true")
	case 'F':
		return d.write("false")
	case 'I':
		n, err := d.uint32()
		if err != nil {
			return err
		}
		return d.write(strconv.FormatInt(int64(int32(n>>1)^-int32(n&1)), 10))
	case 'U':
		n, err := d.uint32()
		if err != nil {
			return err
		}
		return d.write(strconv.FormatUint(uint64(n), 10))
	case 'N':
		n, err := d.double()
		if err != nil {
			return err
		}
		return d.write(double(n))
	case 'Z':
		return d.bigInt()
	case 'S', '"', 'c':
		text, err := d.text(tag)
		if err != nil {
			return err
		}
		return d.quoted(text)
	case '^':
		return d.reference()
	case 'o':
		d.begin()
		return d.object()
	case 'a':
		return d.sparseArray()
	case 'A':
		return d.array()
	case 'D':
		return d.date()
	case 'y', 'x', 'n', 'z', 's':
		return d.wrapped(tag)
	case 'R':
		return d.regExp()
	case ';':
		d.begin()
		return d.collection("new Map([", ':', 2)
	case '\'':
		d.begin()
		return d.collection("new Set([", ',', 1)
	case 'B', 'C', '~':
		return d.buffer(tag)
	case 'r':
		return d.thrown()
	}
	return errUnknown
}

func (d *decoder) text(tag byte) ([]rune, error) {
	size, err := d.uint32()
	if err != nil {
		return nil, err
	}
	body, err := d.bytes(uint64(size))
	if err != nil {
		return nil, err
	}
	switch tag {
	case 'S':
		if !utf8.Valid(body) {
			return nil, errUnknown
		}
		return []rune(string(body)), nil
	case '"':
		characters := make([]rune, len(body))
		for i, c := range body {
			characters[i] = rune(c)
		}
		return characters, nil
	case 'c':
		if len(body)%2 != 0 {
			return nil, errUnknown
		}
		units := make([]uint16, len(body)/2)
		for i := range units {
			units[i] = binary.LittleEndian.Uint16(body[2*i:])
		}
		return joined(units), nil
	}
	return nil, errUnknown
}

func joined(units []uint16) []rune {
	var characters []rune
	for i := 0; i < len(units); i++ {
		c := rune(units[i])
		if utf16.IsSurrogate(c) && i+1 < len(units) {
			if pair := utf16.DecodeRune(c, rune(units[i+1])); pair != utf8.RuneError {
				c = pair
				i++
			}
		}
		characters = append(characters, c)
	}
	return characters
}

func (d *decoder) string() ([]rune, error) {
	tag, err := d.tag()
	if err != nil {
		return nil, err
	}
	return d.text(tag)
}

func (d *decoder) quoted(text []rune) error {
	if err := d.write(`"`); err != nil {
		return err
	}
	if err := d.escaped(text, true); err != nil {
		return err
	}
	return d.write(`"`)
}

func (d *decoder) escaped(text []rune, quoted bool) error {
	for _, c := range text {
		var shown string
		switch {
		case quoted && (c == '"' || c == '\\'):
			shown = `\` + string(c)
		case c == '\n':
			shown = `\n`
		case c == '\r':
			shown = `\r`
		case c == '\t':
			shown = `\t`
		case strconv.IsPrint(c) && c != utf8.RuneError:
			shown = string(c)
		case c < 0x100:
			shown = `\x` + hexadecimal(c, 2)
		case c < 0x10000:
			shown = `\u` + hexadecimal(c, 4)
		default:
			shown = `\u{` + hexadecimal(c, 1) + `}`
		}
		if err := d.write(shown); err != nil {
			return err
		}
	}
	return nil
}

func hexadecimal(c rune, digits int) string {
	text := strconv.FormatInt(int64(c), 16)
	return strings.Repeat("0", max(digits-len(text), 0)) + text
}

func double(n float64) string {
	switch {
	case math.IsNaN(n):
		return "NaN"
	case math.IsInf(n, 1):
		return "Infinity"
	case math.IsInf(n, -1):
		return "-Infinity"
	case n == 0 && math.Signbit(n):
		return "-0"
	}
	text, err := json.Marshal(n)
	if err != nil {
		return "NaN"
	}
	return string(text)
}

func (d *decoder) bigInt() error {
	field, err := d.uint32()
	if err != nil {
		return err
	}
	body, err := d.bytes(uint64(field >> 1))
	if err != nil {
		return err
	}
	if len(body) > mostBigInt {
		return d.write("/* a BigInt of " + strconv.Itoa(len(body)) + " bytes */")
	}
	digits := slices.Clone(body)
	slices.Reverse(digits)
	n := new(big.Int).SetBytes(digits)
	if field&1 != 0 {
		n.Neg(n)
	}
	return d.write(n.String() + "n")
}

func (d *decoder) reference() error {
	id, err := d.uint32()
	if err != nil {
		return err
	}
	if id >= d.next {
		return errUnknown
	}
	if body, ok := d.buffers[id]; ok {
		if tag, err := d.peek(); err == nil && tag == 'V' {
			return d.view(body)
		}
	}
	return d.write("/* an object shown above */")
}

func (d *decoder) object() error {
	if err := d.write("{"); err != nil {
		return err
	}
	if err := d.properties('{', ""); err != nil {
		return err
	}
	return d.write("}")
}

func (d *decoder) properties(end byte, before string) error {
	count := uint32(0)
	for ; ; count++ {
		tag, err := d.tag()
		if err != nil {
			return err
		}
		if tag == end {
			break
		}
		if err := d.write(before); err != nil {
			return err
		}
		if err := d.key(tag); err != nil {
			return err
		}
		if err := d.write(": "); err != nil {
			return err
		}
		if err := d.value(); err != nil {
			return err
		}
		before = ", "
	}
	if want, err := d.uint32(); err != nil || want != count {
		return errUnknown
	}
	return nil
}

func (d *decoder) key(tag byte) error {
	switch tag {
	case 'S', '"', 'c':
		text, err := d.text(tag)
		if err != nil {
			return err
		}
		if name := string(text); isName(name) {
			return d.write(name)
		}
		return d.quoted(text)
	case 'I', 'U', 'N':
		n, err := float64(0), error(nil)
		if tag == 'N' {
			n, err = d.double()
		} else {
			var whole uint32
			whole, err = d.uint32()
			n = float64(whole)
			if tag == 'I' {
				n = float64(int32(whole>>1) ^ -int32(whole&1))
			}
		}
		if err != nil {
			return err
		}
		return d.write(double(n))
	}
	return errUnknown
}

func isName(key string) bool {
	for i, c := range []byte(key) {
		letter := c|0x20 >= 'a' && c|0x20 <= 'z' || c == '_' || c == '$'
		if !letter && (i == 0 || c < '0' || c > '9') {
			return false
		}
	}
	return key != ""
}

func (d *decoder) array() error {
	length, err := d.uint32()
	if err != nil || uint64(length) > uint64(len(d.in)) {
		return errUnknown
	}
	d.begin()
	if err := d.write("["); err != nil {
		return err
	}
	before := ""
	for range length {
		if err := d.write(before); err != nil {
			return err
		}
		before = ", "
		tag, err := d.peek()
		if err != nil {
			return err
		}
		if tag == '-' {
			d.in = d.in[1:]
			err = d.write("/* empty */")
		} else {
			err = d.value()
		}
		if err != nil {
			return err
		}
	}
	return d.endArray(length, '$', before)
}

func (d *decoder) sparseArray() error {
	length, err := d.uint32()
	if err != nil {
		return err
	}
	d.begin()
	if err := d.write("[/* length " + strconv.FormatUint(uint64(length), 10) + " */ "); err != nil {
		return err
	}
	return d.endArray(length, '@', "")
}

func (d *decoder) endArray(length uint32, end byte, before string) error {
	if err := d.properties(end, before); err != nil {
		return err
	}
	if again, err := d.uint32(); err != nil || again != length {
		return errUnknown
	}
	return d.write("]")
}

func (d *decoder) date() error {
	ms, err := d.double()
	if err != nil {
		return err
	}
	d.begin()
	const farthest = 8.64e15
	if math.IsNaN(ms) || math.Abs(ms) > farthest {
		return d.write("new Date(NaN)")
	}
	when := time.UnixMilli(int64(ms)).UTC()
	if when.Year() < 0 || when.Year() > 9999 {
		return d.write("new Date(" + double(ms) + ")")
	}
	return d.write(`new Date("` + when.Format("2006-01-02T15:04:05.000Z") + `")`)
}

func (d *decoder) wrapped(tag byte) error {
	d.begin()
	switch tag {
	case 'y':
		return d.write("new Boolean(true)")
	case 'x':
		return d.write("new Boolean(false)")
	case 'n':
		n, err := d.double()
		if err != nil {
			return err
		}
		return d.write("new Number(" + double(n) + ")")
	case 'z':
		if err := d.write("Object("); err != nil {
			return err
		}
		if err := d.bigInt(); err != nil {
			return err
		}
		return d.write(")")
	}
	text, err := d.string()
	if err != nil {
		return err
	}
	if err := d.write("new String("); err != nil {
		return err
	}
	if err := d.quoted(text); err != nil {
		return err
	}
	return d.write(")")
}

const regExpFlags = "gimyusldv"

func (d *decoder) regExp() error {
	d.begin()
	pattern, err := d.string()
	if err != nil {
		return err
	}
	bits, err := d.uint32()
	if err != nil || bits >= 1<<len(regExpFlags) {
		return errUnknown
	}
	var flags []byte
	for i := range len(regExpFlags) {
		if bits&(1<<i) != 0 {
			flags = append(flags, regExpFlags[i])
		}
	}
	slices.Sort(flags)
	if err := d.write("/"); err != nil {
		return err
	}
	if err := d.escaped(pattern, false); err != nil {
		return err
	}
	return d.write("/" + string(flags))
}

func (d *decoder) collection(name string, end byte, each int) error {
	if err := d.write(name); err != nil {
		return err
	}
	count, before := uint32(0), ""
	for {
		tag, err := d.peek()
		if err != nil {
			return err
		}
		if tag == end {
			d.in = d.in[1:]
			break
		}
		if err := d.write(before); err != nil {
			return err
		}
		before = ", "
		if err := d.entry(each); err != nil {
			return err
		}
		count += uint32(each)
	}
	if want, err := d.uint32(); err != nil || want != count {
		return errUnknown
	}
	return d.write("])")
}

func (d *decoder) entry(each int) error {
	if each == 1 {
		return d.value()
	}
	for _, mark := range []string{"[", ", "} {
		if err := d.write(mark); err != nil {
			return err
		}
		if err := d.value(); err != nil {
			return err
		}
	}
	return d.write("]")
}

func (d *decoder) buffer(tag byte) error {
	id := d.begin()
	size, err := d.number()
	if err != nil {
		return err
	}
	if tag == '~' {
		if most, err := d.number(); err != nil || size > most {
			return errUnknown
		}
	}
	body, err := d.bytes(size)
	if err != nil {
		return err
	}
	d.buffers[id] = body
	if next, err := d.peek(); err == nil && next == 'V' {
		return d.view(body)
	}
	return d.raw("ArrayBuffer", body)
}

func (d *decoder) raw(kind string, body []byte) error {
	more := ""
	if len(body) > shownBytes {
		more = "..."
	}
	return d.write("/* " + kind + " of " + strconv.Itoa(len(body)) + " bytes: " + hex.EncodeToString(body[:min(len(body), shownBytes)]) + more + " */")
}

type element struct {
	name  string
	width uint64
	show  func([]byte) string
}

func integer(n int64) string { return strconv.FormatInt(n, 10) }

var elements = map[byte]element{
	'b': {"Int8Array", 1, func(b []byte) string { return integer(int64(int8(b[0]))) }},
	'B': {"Uint8Array", 1, func(b []byte) string { return integer(int64(b[0])) }},
	'C': {"Uint8ClampedArray", 1, func(b []byte) string { return integer(int64(b[0])) }},
	'w': {"Int16Array", 2, func(b []byte) string { return integer(int64(int16(binary.LittleEndian.Uint16(b)))) }},
	'W': {"Uint16Array", 2, func(b []byte) string { return integer(int64(binary.LittleEndian.Uint16(b))) }},
	'd': {"Int32Array", 4, func(b []byte) string { return integer(int64(int32(binary.LittleEndian.Uint32(b)))) }},
	'D': {"Uint32Array", 4, func(b []byte) string { return integer(int64(binary.LittleEndian.Uint32(b))) }},
	'f': {"Float32Array", 4, func(b []byte) string {
		return double(float64(math.Float32frombits(binary.LittleEndian.Uint32(b))))
	}},
	'F': {"Float64Array", 8, func(b []byte) string { return double(math.Float64frombits(binary.LittleEndian.Uint64(b))) }},
	'q': {"BigInt64Array", 8, func(b []byte) string { return integer(int64(binary.LittleEndian.Uint64(b))) + "n" }},
	'Q': {"BigUint64Array", 8, func(b []byte) string { return strconv.FormatUint(binary.LittleEndian.Uint64(b), 10) + "n" }},
	'h': {"Float16Array", 2, nil},
	'?': {"DataView", 1, nil},
}

func (d *decoder) view(buffer []byte) error {
	d.in = d.in[1:]
	if len(d.in) == 0 {
		return errUnknown
	}
	kind, known := elements[d.in[0]]
	d.in = d.in[1:]
	offset, err1 := d.number()
	length, err2 := d.number()
	_, err3 := d.uint32()
	if errors.Join(err1, err2, err3) != nil || !known || offset > uint64(len(buffer)) || length > uint64(len(buffer))-offset ||
		offset%kind.width != 0 || length%kind.width != 0 {
		return errUnknown
	}
	d.begin()
	body := buffer[offset : offset+length]
	if kind.show == nil {
		return d.raw(kind.name, body)
	}
	if err := d.write("new " + kind.name + "(["); err != nil {
		return err
	}
	for before := ""; len(body) > 0; body, before = body[kind.width:], ", " {
		if err := d.write(before + kind.show(body)); err != nil {
			return err
		}
	}
	return d.write("])")
}

var errorNames = map[byte]string{'E': "EvalError", 'R': "RangeError", 'F': "ReferenceError", 'S': "SyntaxError", 'T': "TypeError", 'U': "URIError"}

func (d *decoder) thrown() error {
	d.begin()
	part, err := d.errorPart()
	if err != nil {
		return err
	}
	name, special := errorNames[part]
	if special {
		part, err = d.errorPart()
	} else {
		name = "Error"
	}
	if err == nil {
		err = d.write("new " + name + "(")
	}
	if err == nil && part == 'm' {
		var message []rune
		if message, err = d.string(); err == nil {
			err = d.quoted(message)
		}
		if err == nil {
			part, err = d.errorPart()
		}
	}
	if err == nil && part == 's' {
		if _, err = d.string(); err == nil {
			part, err = d.errorPart()
		}
	}
	if err == nil && part == 'c' {
		if err = d.write(", {cause: "); err == nil {
			err = d.value()
		}
		if err == nil {
			err = d.write("}")
		}
		if err == nil {
			part, err = d.errorPart()
		}
	}
	switch {
	case err != nil:
		return err
	case part != '.':
		return errUnknown
	}
	return d.write(")")
}

func (d *decoder) errorPart() (byte, error) {
	if len(d.in) == 0 {
		return 0, errUnknown
	}
	part := d.in[0]
	d.in = d.in[1:]
	return part, nil
}
