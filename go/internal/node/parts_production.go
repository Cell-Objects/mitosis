//go:build !cellobjects_testhooks

package node

func testWithoutPart(func(string) (string, bool)) string { return "" }

func takeOut[T any](set T, _ string) T { return set }
