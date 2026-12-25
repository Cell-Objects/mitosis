package schedule

import "github.com/Cell-Objects/mitosis-go/go/internal/core/option"

func WebsocketCloseCodeIsAllowed(code uint16) bool {
	return (code >= 1000 && code <= 1003) || (code >= 1007 && code <= 1014) || (code >= 3000 && code <= 4999)
}

func WebsocketEchoClose(peerCode uint16, peerWasClean, handlerSentClose bool) option.Opt[uint16] {
	switch {
	case handlerSentClose:
		return option.None[uint16]()
	case !peerWasClean:
		if peerCode == 1002 || peerCode == 1007 {
			return option.Some(peerCode)
		}
		return option.None[uint16]()
	case peerCode == 1005:
		return option.Some(uint16(1000))
	}
	return option.Some(peerCode)
}

type webSocketScanState uint8

const (
	webSocketScanOpcode webSocketScanState = iota
	webSocketScanLength
	webSocketScanExtendedLength
	webSocketScanPayload
	webSocketScanStopped
)

type WebSocketCloseScanner struct {
	state            webSocketScanState
	lengthRemaining  uint8
	lengthValue      uint64
	payloadRemaining uint64
}

func (s *WebSocketCloseScanner) Observe(bytes []byte) {
	for len(bytes) > 0 {
		b := bytes[0]
		switch s.state {
		case webSocketScanOpcode:
			if b&0x0f == 8 {
				s.state = webSocketScanStopped
			} else {
				s.state = webSocketScanLength
			}
		case webSocketScanLength:
			switch {
			case b == 0:
				s.state = webSocketScanOpcode
			case b <= 125:
				s.state = webSocketScanPayload
				s.payloadRemaining = uint64(b)
			case b == 126:
				s.state = webSocketScanExtendedLength
				s.lengthRemaining, s.lengthValue = 2, 0
			case b == 127:
				s.state = webSocketScanExtendedLength
				s.lengthRemaining, s.lengthValue = 8, 0
			default:
				s.state = webSocketScanStopped
			}
		case webSocketScanExtendedLength:
			if s.lengthRemaining == 8 && b&0x80 != 0 {
				s.state = webSocketScanStopped
			} else {
				s.lengthValue = s.lengthValue<<8 | uint64(b)
				s.lengthRemaining--
				if s.lengthRemaining == 0 {
					if s.lengthValue == 0 {
						s.state = webSocketScanOpcode
					} else {
						s.state = webSocketScanPayload
						s.payloadRemaining = s.lengthValue
					}
				}
			}
		case webSocketScanPayload:
			count := min(s.payloadRemaining, uint64(len(bytes)))
			s.payloadRemaining -= count
			bytes = bytes[count:]
			if s.payloadRemaining == 0 {
				s.state = webSocketScanOpcode
			}
			continue
		case webSocketScanStopped:
			return
		}
		bytes = bytes[1:]
	}
}

func (s *WebSocketCloseScanner) CanAppendClose() bool {
	return s.state == webSocketScanOpcode
}
