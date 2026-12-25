package diagnosecmd

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/Cell-Objects/mitosis-go/go/internal/cli/common"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/peerauth"
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/records"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/httpstatus"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"
	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
)

const maxProbeResponse = 4096

type prober struct {
	env    *common.Env
	auth   *peerauth.Auth
	client *http.Client
}

func (p *prober) probe(ctx context.Context, node records.NodeLease) error {
	if node.ProbePublicKey == "" {
		return fmt.Errorf("node %s has no signed-probe key; restart it with a current cellobjects", node.Node)
	}
	if node.PeerProtocol != peerauth.ProtocolVersion {
		return fmt.Errorf("node %s speaks incompatible peer protocol %d", node.Node, node.PeerProtocol)
	}
	var random [32]byte
	_, _ = rand.Read(random[:])
	challenge := hex.EncodeToString(random[:])

	headers, err := p.auth.SignedHeaders(http.MethodGet, protocol.ProbePath, nil, node.Node)
	if err != nil {
		return err
	}
	token, err := outcome.Optional(p.env.OperatorToken())
	if err != nil {
		return err
	}
	unreachable := func(err error) error {
		return fmt.Errorf("connect directly to node %s at %s: %w", node.Node, node.Addr, err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+node.Addr+protocol.ProbePath, nil)
	if err != nil {
		return unreachable(err)
	}
	request.Header = headers
	if token.IsSome() {
		request.Header.Set("Authorization", "Bearer "+token.Value)
	}
	request.Header.Set(protocol.ProbeChallengeHeader, challenge)
	response, err := p.client.Do(request)
	if err != nil {
		return unreachable(err)
	}
	defer func() { _ = response.Body.Close() }()
	if err := refusal(node.Node, response, token.IsSome()); err != nil {
		return err
	}
	if err := peerauth.ValidateResponse(response.Header); err != nil {
		return err
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxProbeResponse+1))
	if err != nil {
		return fmt.Errorf("read signed peer probe: %w", err)
	}
	if len(body) > maxProbeResponse {
		return fmt.Errorf("node %s returned an oversized probe", node.Node)
	}
	var answer protocol.ProbeAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		return fmt.Errorf("decode signed peer probe: %w", err)
	}
	return verify(node, challenge, answer)
}

func refusal(node string, response *http.Response, sentToken bool) error {
	code := response.StatusCode
	status := "HTTP " + httpStatus(code)
	if reason, refused := common.TokenRefusal(response, sentToken); refused {
		return fmt.Errorf("node %s: %s (%s)", node, reason, status)
	}
	switch {
	case code >= 200 && code <= 299:
		return nil
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		return fmt.Errorf("node %s rejected the signed probe (%s)", node, status)
	}
	return fmt.Errorf("node %s probe failed with %s; an intermediary may have answered instead of the node", node, status)
}

func httpStatus(code int) string { return httpstatus.Display(code) }

func verify(expected records.NodeLease, challenge string, answer protocol.ProbeAnswer) error {
	if answer.Version != protocol.ProbeVersion || answer.Node != expected.Node ||
		answer.Advertise != expected.Addr || answer.Challenge != challenge {
		return errors.New("signed peer probe identity or challenge mismatch")
	}
	key, err := decodeHex(expected.ProbePublicKey, ed25519.PublicKeySize)
	if err != nil {
		return fmt.Errorf("invalid peer probe public key in node lease: %w", err)
	}
	signature, err := decodeHex(answer.Signature, ed25519.SignatureSize)
	if err != nil {
		return fmt.Errorf("invalid peer probe signature encoding: %w", err)
	}
	if !ed25519.Verify(key, answer.SignedText(), signature) {
		return errors.New("peer probe signature verification failed")
	}
	return nil
}

func decodeHex(text string, size int) ([]byte, error) {
	if len(text) != size*2 {
		return nil, errors.New("incorrect hexadecimal length")
	}
	raw, err := hex.DecodeString(text)
	if err != nil || hex.EncodeToString(raw) != text {
		return nil, errors.New("hexadecimal must be lowercase ASCII")
	}
	return raw, nil
}
