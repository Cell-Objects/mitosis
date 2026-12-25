package deploy

import (
	"errors"
	"fmt"
	"slices"
)

func (b *bindingReader) d1Openers() error {
	entries, err := b.list("d1_openers")
	if err != nil {
		return err
	}
	for _, entry := range entries {
		opener, ok := entry.(map[string]any)
		if !ok {
			return errors.New("a d1_openers entry must be an object with a `binding` name")
		}
		value, found := opener["binding"]
		if !found {
			return errors.New("a d1_openers entry has no `binding` name")
		}
		name, ok := value.(string)
		if !ok {
			return errors.New("a d1_openers entry's `binding` must be a string")
		}
		if !validBinding(name) {
			return errors.New("d1_openers: invalid binding name " + quoted(name))
		}
		if unsupported := unknownKeys(opener, "binding"); len(unsupported) > 0 {
			return fmt.Errorf("d1 opener %s sets `%s`; a d1_openers entry has only `binding`", name, unsupported[0])
		}
		b.add(map[string]any{"type": "d1_opener", "name": name})
		b.openers++
	}
	if len(entries) > 0 && !slices.Contains(b.project.doClasses, D1Class) {
		b.addRuntimeClass(D1Class)
	}
	return nil
}

func needsD1Open(metadata map[string]any) bool {
	bindings, _ := metadata["bindings"].([]any)
	return slices.ContainsFunc(bindings, func(binding any) bool {
		kind, _ := textMember(binding, "type")
		return kind == "d1_opener"
	})
}
