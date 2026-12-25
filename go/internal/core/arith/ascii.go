package arith

func IsASCIIAlnum(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func IsASCIIDigit(b byte) bool { return b >= '0' && b <= '9' }

func IsASCIIHexDigit(b byte) bool {
	return IsASCIIDigit(b) || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func AllDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if !IsASCIIDigit(s[i]) {
			return false
		}
	}
	return true
}

func ASCIIEqualFold(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		x, y := a[i], b[i]
		if x >= 'A' && x <= 'Z' {
			x += 'a' - 'A'
		}
		if y >= 'A' && y <= 'Z' {
			y += 'a' - 'A'
		}
		if x != y {
			return false
		}
	}
	return true
}
