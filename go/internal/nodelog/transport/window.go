package transport

import "sync"

type StreamWindow struct {
	appends, bytes uint64

	mu        sync.Mutex
	lanes     []laneLoad
	watermark uint64
}

type laneLoad struct{ inflight, bytes, acked uint64 }

func NewStreamWindow(appends, bytes uint64, members int) *StreamWindow {
	return &StreamWindow{appends: appends, bytes: bytes, lanes: make([]laneLoad, members)}
}

func (w *StreamWindow) Admit() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, lane := range w.lanes {
		if lane.inflight >= w.appends || lane.bytes >= w.bytes {
			return false
		}
	}
	return true
}

func (w *StreamWindow) submitted(lane int, bytes uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lanes[lane].inflight++
	w.lanes[lane].bytes += bytes
}

func (w *StreamWindow) answered(lane int, bytes uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lanes[lane].inflight--
	w.lanes[lane].bytes -= bytes
}

func (w *StreamWindow) confirmed(lane int, end uint64) (uint64, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lanes[lane].acked = max(w.lanes[lane].acked, end)
	lowest := w.lanes[0].acked
	for _, lane := range w.lanes {
		lowest = min(lowest, lane.acked)
	}
	if lowest <= w.watermark {
		return w.watermark, false
	}
	w.watermark = lowest
	return lowest, true
}
