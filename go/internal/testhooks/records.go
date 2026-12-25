package testhooks

type Rows struct {
	Cell    string `json:"cell"`
	Epoch   uint64 `json:"epoch"`
	First   uint64 `json:"first"`
	Last    uint64 `json:"last"`
	Durable uint64 `json:"durable"`
}

type ProofRecord struct {
	Session  string   `json:"session"`
	LogEpoch uint64   `json:"log_epoch"`
	FirstSeq uint64   `json:"first_seq,omitempty"`
	LastSeq  uint64   `json:"last_seq,omitempty"`
	Rows     []Rows   `json:"rows,omitempty"`
	Members  []string `json:"members,omitempty"`
	Tiered   *bool    `json:"tiered,omitempty"`
}
