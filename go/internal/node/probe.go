package node

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"

	"github.com/Cell-Objects/mitosis-go/go/internal/policy/protocol"
)

type prober struct {
	key ed25519.PrivateKey
}

func newProber(random io.Reader) (*prober, error) {
	_, key, err := ed25519.GenerateKey(random)
	if err != nil {
		return nil, err
	}
	return &prober{key: key}, nil
}

func (p *prober) publicKey() string {
	public, _ := p.key.Public().(ed25519.PublicKey)
	return hex.EncodeToString(public)
}

var errBadChallenge = errors.New("probe challenge must be 32 lowercase hexadecimal bytes")

func (p *prober) respond(node, advertise, challenge string) ([]byte, error) {
	raw, err := hex.DecodeString(challenge)
	if err != nil || len(raw) != 32 || hex.EncodeToString(raw) != challenge {
		return nil, errBadChallenge
	}
	answer := protocol.ProbeAnswer{Version: protocol.ProbeVersion, Node: node, Advertise: advertise, Challenge: challenge}
	answer.Signature = hex.EncodeToString(ed25519.Sign(p.key, answer.SignedText()))
	return json.Marshal(answer)
}
