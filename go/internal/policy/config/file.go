package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
)

const configVar = "CELLOBJECTS_CONFIG"

type File map[string]string

type From uint8

const (
	FromDefault From = iota
	FromFile
	FromEnvironment
)

func (f From) String() string {
	switch f {
	case FromDefault:
		return "default"
	case FromFile:
		return "file"
	case FromEnvironment:
		return "environment"
	}
	return "unknown"
}

func ParseFile(data []byte) (File, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	open, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("the settings file is not JSON: %w", err)
	}
	if delim, ok := open.(json.Delim); !ok || delim != '{' {
		return nil, errors.New("the settings file must be one JSON object of settings")
	}
	file := File{}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("the settings file is not JSON: %w", err)
		}
		name, _ := token.(string)
		var value any
		if err := dec.Decode(&value); err != nil {
			return nil, fmt.Errorf("the settings file is not JSON at %s: %w", name, err)
		}
		if _, twice := file[name]; twice {
			return nil, fmt.Errorf("%s is given twice in the settings file", name)
		}
		text, err := fileValue(name, value)
		if err != nil {
			return nil, err
		}
		file[name] = text
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("the settings file is not JSON: %w", err)
	}
	if _, err := dec.Token(); !outcome.Ended(err) {
		return nil, errors.New("the settings file must be one JSON object of settings, and nothing after it")
	}
	return file, nil
}

func fileValue(name string, value any) (string, error) {
	row, ok := Lookup(name)
	switch {
	case !ok:
		return "", fmt.Errorf("%s in the settings file is no setting", name)
	case name == configVar:
		return "", fmt.Errorf("%s cannot be set in the settings file itself", name)
	case row.Kind == KindPrefix:
		return "", fmt.Errorf("%s in the settings file names a family of settings, not one", name)
	case row.Origin == Removed:
		return "", fmt.Errorf("%s is removed; %s", name, row.Instead)
	case row.Origin == TestHook:
		return "", fmt.Errorf("%s is a test hook, not a setting of the settings file", name)
	case row.FromProcess():
		return "", fmt.Errorf("%s is read from the process environment only; set it there, not in the settings file", name)
	}
	wrong := func(want string) error {
		if row.Secret || row.Kind == KindURL {
			return fmt.Errorf("%s in the settings file must be %s", name, want)
		}
		shown, _ := json.Marshal(value)
		return fmt.Errorf("%s in the settings file must be %s, not %s", name, want, shown)
	}
	switch row.Kind {
	case KindUint, KindPositive, KindMillis, KindSeconds, KindBytes, KindMiB:
		number, ok := value.(json.Number)
		if !ok || strings.ContainsAny(number.String(), "-+.eE") {
			return "", wrong("a whole number")
		}
		return number.String(), nil
	case KindFlag:
		flag, ok := value.(bool)
		if !ok {
			return "", wrong("true or false")
		}
		if flag {
			return "1", nil
		}
		return "0", nil
	case KindEnum, KindText, KindPath, KindURL, KindList, KindMarker:
		text, ok := value.(string)
		if !ok {
			return "", wrong("a string")
		}
		return text, nil
	case KindUnknown, KindPrefix:
	}
	return "", fmt.Errorf("%s cannot be set in the settings file", name)
}

func (f File) Under(env Source) Source {
	return func(name string) (string, bool) {
		if value, set := env(name); set {
			return value, true
		}
		value, set := f[name]
		return value, set
	}
}

func (f File) From(env Source, name string) From {
	if _, set := env(name); set {
		return FromEnvironment
	}
	if _, set := f[name]; set {
		return FromFile
	}
	return FromDefault
}

type Set struct {
	Name, Value string
	From        From
}

func Sets(env Source, file File) []Set {
	var sets []Set
	for _, row := range Settings {
		if row.Kind == KindPrefix || row.Origin != Celld && row.Origin != GoOnly {
			continue
		}
		from := file.From(env, row.Name)
		if from == FromDefault {
			continue
		}
		value, _ := file.Under(env)(row.Name)
		if row.Secret || row.Kind == KindURL {
			value = "(redacted)"
		}
		sets = append(sets, Set{Name: row.Name, Value: value, From: from})
	}
	return sets
}
