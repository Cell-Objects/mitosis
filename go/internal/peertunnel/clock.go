package peertunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	question, err := auth.SignedHeaders(http.MethodPost, peerauth.ClockPath, nil, peer.Node)
	if err != nil {
		return fleetclock.Reply{}, err
	}
	c.options.Authorize(question)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+peer.Addr+peerauth.ClockPath, nil)
	if err != nil {
		return fleetclock.Reply{}, err
	}
	request.Header = question
	response, err := c.conns.RoundTrip(request)
	if err != nil {
		return fleetclock.Reply{}, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxClockAnswer))
	if err != nil {
		return fleetclock.Reply{}, err
	}
	from, ok := auth.ReadAnswer(question, http.MethodPost, peerauth.ClockPath, response.StatusCode, response.Header, body).(peerauth.Served)
	if !ok || from.Node != peer.Node || response.StatusCode != http.StatusOK {
		return fleetclock.Reply{}, fmt.Errorf("no signed answer of %s to this question: status %d, %.100q", peer.Node, response.StatusCode, body)
	}
	var answer fleetclock.Reply
	if err := json.Unmarshal(body, &answer); err != nil {
		return fleetclock.Reply{}, err
	}
	if answer.Machine == "" {
		return fleetclock.Reply{}, errors.New(peer.Node + " does not say which machine it is on")
	}
	return answer, nil
}
