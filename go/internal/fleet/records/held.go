package records

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

func CheckHeld(prior, next []byte) error {
	written, err := DecodeNodeLease(next)
	if err != nil {
		return fmt.Errorf("the lease written does not decode: %w", err)
	}
	var before NodeLease
	if prior != nil {
		if before, err = DecodeNodeLease(prior); err != nil {
			return fmt.Errorf("the lease replaced does not decode: %w", err)
		}
	}
	if !written.Writer.Run.IsZero() && written.Writer.Run.String() == written.Generation {
		switch {
		case written.Held != written.Writer:
			return fmt.Errorf("the holder %s wrote held %+v beside its writer %+v", written.Generation, written.Held, written.Writer)
		case before.Held.Run == written.Held.Run && written.Held.Seq <= before.Held.Seq:
			return fmt.Errorf("the holder %s wrote held %d over its own %d", written.Generation, written.Held.Seq, before.Held.Seq)
		}
		return nil
	}
	if carried, was := rawField(next, "held"), rawField(prior, "held"); !bytes.Equal(carried, was) {
		return fmt.Errorf("a writer that does not hold the lease (%+v, the lease of %s) wrote held %s over %s",
			written.Writer, written.Generation, carried, was)
	}
	return nil
}

func rawField(body []byte, name string) json.RawMessage {
	var fields map[string]json.RawMessage
	if body == nil || json.Unmarshal(body, &fields) != nil {
		return nil
	}
	return fields[name]
}

func CheckLeaseWrite(key string, prior, next []byte) error {
	at := strings.LastIndex(key, NodeLeasePrefix)
	if at < 0 {
		return nil
	}
	if node, ok := NodeFromLeaseKey(key[at:]); !ok || strings.Contains(node, "/") {
		return nil
	}
	return CheckHeld(prior, next)
}
