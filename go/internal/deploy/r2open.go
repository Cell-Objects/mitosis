package deploy

import (
	"errors"
	"fmt"
	"slices"
)

func ValidBinding(name string) bool { return validBinding(name) }

func ValidResourceName(name string) bool { return validResourceName(name) }

func (b *bindingReader) r2RemoteOpeners() error {
	entries, err := b.list("r2_remote_openers")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		opener, ok := entry.(map[string]any)
		if !ok {
			return errors.New("an r2_remote_openers entry must be an object with a `binding` name")
		}
		value, found := opener["binding"]
		if !found {
			return errors.New("an r2_remote_openers entry has no `binding` name")
		}
		name, ok := value.(string)
		if !ok {
			return errors.New("an r2_remote_openers entry's `binding` must be a string")
		}
		if !validBinding(name) {
			return errors.New("r2_remote_openers: invalid binding name " + quoted(name))
		}
		if unsupported := unknownKeys(opener, "binding"); len(unsupported) > 0 {
			return fmt.Errorf("r2 remote opener %s sets `%s`; an r2_remote_openers entry has only `binding`", name, unsupported[0])
		}
		b.add(map[string]any{"type": "r2_remote_opener", "name": name})
		b.openers++
		b.project.hasR2 = true
	}
	return nil
}

func needsR2RemoteOpen(metadata map[string]any) bool {
	bindings, _ := metadata["bindings"].([]any)
	return slices.ContainsFunc(bindings, func(binding any) bool {
		kind, _ := textMember(binding, "type")
		return kind == "r2_remote_opener"
	})
}
