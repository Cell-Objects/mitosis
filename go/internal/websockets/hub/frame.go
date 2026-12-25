package hub

import (
	"unicode/utf8"

	"github.com/gorilla/websocket"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/schedule"
)

type opcode byte

const (
	opText   opcode = websocket.TextMessage
	opBinary opcode = websocket.BinaryMessage
	opClose  opcode = websocket.CloseMessage
	opPong   opcode = websocket.PongMessage
)

const maxControl = 125

type Message struct {
	Text bool
	Data []byte
}

func closePayload(code uint16, reason string) []byte {
	if !schedule.WebsocketCloseCodeIsAllowed(code) {
		return nil
	}
	if limit := maxControl - 2; len(reason) > limit {
		reason = reason[:limit]
		for len(reason) > 0 && !utf8.ValidString(reason) {
			reason = reason[:len(reason)-1]
		}
	}
	return websocket.FormatCloseMessage(int(code), reason)
}
