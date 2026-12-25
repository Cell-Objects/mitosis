package replicator

import "sync"

type sinks struct {
	shipper Shipper
	bundler Bundler
}

type registration struct {
	mu      sync.Mutex
	current *sinks
}

func (r *Replicator) Register(shipper Shipper, bundler Bundler) (unregister func(), ok bool) {
	installed := &sinks{traceShipper(shipper), bundler}
	r.registration.mu.Lock()
	if r.tasks.isStopped() {
		r.registration.mu.Unlock()
		return func() {}, false
	}
	r.registration.current = installed
	r.registration.mu.Unlock()
	r.dirtyShip.notify()
	r.dirty.notify()
	return func() {
		r.registration.mu.Lock()
		defer r.registration.mu.Unlock()
		if r.registration.current == installed {
			r.registration.current = nil
		}
	}, true
}

func (r *Replicator) registered() *sinks {
	r.registration.mu.Lock()
	defer r.registration.mu.Unlock()
	return r.registration.current
}

func (r *Replicator) Registered() bool { return r.registered() != nil }
