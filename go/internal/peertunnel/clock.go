package peertunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/Cell-Objects/mitosis-go/go/internal/alarm/fleetclock"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
)

const maxClockAnswer = 4 << 10

func (s *Server) AnswerClock(auth *peerauth.Auth, machine string, myTime func() time.Time) {
	s.clock = func(w http.ResponseWriter, r *http.Request) {
		arrived := time.Now()
		if err := auth.VerifyClockQuestion(r.Header, auth.Source()); err != nil {
			Deny(w, err)
			return
		}
		answer := fleetclock.Reply{Machine: machine, Held: time.Since(arrived)}
		answer.Time = myTime()
		body, err := json.Marshal(answer)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for name, values := range auth.SignAnswer(r.Header, http.MethodPost, peerauth.ClockPath, http.StatusOK, peerauth.NoCode, body) {
			w.Header()[name] = values
		}
		_, _ = w.Write(body)
	}
}

func (c *Client) AskClock(ctx context.Context, auth *peerauth.Auth, peer Peer) (fleetclock.Reply, error) {
	ask := peerauth.Asker{Auth: auth, Carrier: c.conns, Authorize: c.options.Authorize}
	said, err := ask.Ask(ctx, peerauth.Target{Node: peer.Node, Addr: peer.Addr}, peerauth.ClockPath, nil, maxClockAnswer)
	if err != nil {
		return fleetclock.Reply{}, err
	}
	if said.Status != http.StatusOK {
		return fleetclock.Reply{}, fmt.Errorf("%s does not say its time: status %d, %.100q", peer.Node, said.Status, peerauth.Words(said))
	}
	var answer fleetclock.Reply
	if err := json.Unmarshal(said.Body, &answer); err != nil {
		return fleetclock.Reply{}, err
	}
	if answer.Machine == "" {
		return fleetclock.Reply{}, errors.New(peer.Node + " does not say which machine it is on")
	}
	return answer, nil
}
