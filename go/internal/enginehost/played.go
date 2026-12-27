package enginehost

func Played(instance *Instance) *Engine {
	return &Engine{current: instance, changed: make(chan struct{}), demand: make(chan struct{})}
}
