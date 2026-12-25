//go:build !cellobjects_testhooks

package node

import (
	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/bucket"
	"github.com/Cell-Objects/mitosis-go/go/internal/nodelog/store"
)

func testOutage(objects bucket.Bucket, _ func(string) (string, bool)) bucket.Bucket { return objects }

func testLogOutage(store *bucket.Store, _ func(string) (string, bool)) *bucket.Store { return store }

func testDrainTokenTTLMs(func(string) (string, bool)) uint64 { return 0 }

func testQueueBatches(func(string) (string, bool)) int { return 0 }

func followerFS(func(string) (string, bool)) store.FS { return store.OS{} }

func testRefusedApp(func(string) (string, bool), string) error { return nil }
