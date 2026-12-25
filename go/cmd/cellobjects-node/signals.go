package main

import (
	"context"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"
)

var stopSignal atomic.Pointer[syscall.Signal]

func signalContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	received := make(chan os.Signal, 1)
	signal.Notify(received, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		select {
		case got := <-received:
			if sig, ok := got.(syscall.Signal); ok {
				stopSignal.Store(&sig)
			}
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(received)
		cancel()
	}
}

func dieBySignal() {
	sig := stopSignal.Load()
	if sig == nil {
		return
	}
	signal.Reset(*sig)
	_ = syscall.Kill(os.Getpid(), *sig)
	time.Sleep(time.Second)
	os.Exit(128 + int(*sig))
}
