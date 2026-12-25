package host

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/conn"
	"github.com/Cell-Objects/mitosis-go/go/internal/engine/wire"
)

type version struct{ epoch, sequence uint64 }

func versionOf(v *wire.Version) version {
	return version{epoch: v.GetEpoch(), sequence: v.GetSequence()}
}

func (v version) newer(old version) bool {
	return v.epoch > old.epoch || v.epoch == old.epoch && v.sequence > old.sequence
}

func ofThisEpoch(v version, epoch uint64) bool { return v == (version{}) || v.epoch == epoch }

func stale(v, kept version) bool { return v != (version{}) && kept.newer(v) }

func (h *Host) detachLocked(sock *socket) {
	if sock.node != nil && !sock.lost && !sock.endTold && !(sock.worker && sock.ended) {
		h.detached[sock.id] = sock.node
	}
}

func (h *Host) told(id uint64, node *conn.Node) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if sock := h.sockets[id]; sock != nil && sock.node == node {
		sock.endTold = true
	}
	if h.detached[id] == node {
		delete(h.detached, id)
	}
}

func (h *Host) Late() uint64 { return h.late.Load() }
