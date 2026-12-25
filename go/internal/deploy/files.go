package deploy

import (
	"fmt"
	"os"
	"unicode/utf8"

	"github.com/Cell-Objects/mitosis-go/go/internal/oserror"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

func readText(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, oserror.Rust(err))
	}
	if !utf8.Valid(raw) {
		return "", fmt.Errorf("read %s: stream did not contain valid UTF-8", path)
	}
	return string(raw), nil
}

func readOptional(path string) outcome.Read[string] {
	read := outcome.File(readText(path))
	traceFile(path, read)
	return read
}
