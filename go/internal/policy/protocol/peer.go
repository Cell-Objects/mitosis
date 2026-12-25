package protocol

const (
	HandoffPath          = "/peer/handoff"
	ProbePath            = "/peer/probe"
	ProbeChallengeHeader = "X-Cells-Probe-Challenge"
	AlarmNotePath        = "/peer/alarm/note"
)

type AlarmNoteRequest struct {
	Cell string `json:"cell"`
	AtMs int64  `json:"at_ms"`
}

type HandoffRequest struct {
	Cell          string `json:"cell"`
	ReleasedEpoch uint64 `json:"releasedEpoch"`
}

type HandoffResponse struct {
	Node         string `json:"node"`
	Addr         string `json:"addr"`
	Epoch        uint64 `json:"epoch"`
	PeerProtocol uint16 `json:"peerProtocol"`
	Published    bool   `json:"published"`
}

const ProbeVersion = 1

type ProbeAnswer struct {
	Version   uint8  `json:"version"`
	Node      string `json:"node"`
	Advertise string `json:"advertise"`
	Challenge string `json:"challenge"`
	Signature string `json:"signature"`
}

func (a ProbeAnswer) SignedText() []byte {
	return []byte("cells-peer-probe-v1\n" + a.Node + "\n" + a.Advertise + "\n" + a.Challenge)
}
