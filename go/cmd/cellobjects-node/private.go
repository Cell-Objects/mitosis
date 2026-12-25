package main

import "github.com/Cell-Objects/mitosis-go/go/internal/cli/common"

var keepVisible = func(*common.Env) bool { return false }

func makePrivate(env *common.Env) error {
	if keepVisible(env) {
		return nil
	}
	return undumpable()
}
