package fetch

import "crypto/tls"

const maxSession = 16 << 10

type smallSessions struct{ tls.ClientSessionCache }

func (s smallSessions) Put(origin string, session *tls.ClientSessionState) {
	if ticket, state, err := session.ResumptionState(); err == nil && state != nil {
		if bytes, err := state.Bytes(); err != nil || len(ticket)+len(bytes) > maxSession {
			session = nil
		}
	}
	s.ClientSessionCache.Put(origin, session)
}
