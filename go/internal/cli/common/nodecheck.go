package common

import "github.com/Cell-Objects/mitosis-go/go/internal/policy/outcome"

import (
	"fmt"
	"strings"
)

const MaxRequestBodyBytes = 1 << 30

var unhonoured = []struct {
	names []string
	why   string
	none  func(value string) bool
}{
	{
		[]string{"CELLOBJECTS_ASSET_CACHE_DIR", "CELLOBJECTS_ASSET_CACHE_BYTES"},
		"this cellobjects build keeps a deployment's static files whole, in the node's data directory; remove this setting",
		func(string) bool { return false },
	},
	{
		[]string{"CELLOBJECTS_CONTAINER_RUNTIME"}, "this cellobjects build runs no containers; remove this setting",
		func(value string) bool { return value == "" },
	},
	{
		[]string{"CELLOBJECTS_CONTAINER_DNS"}, "this cellobjects build runs no containers; remove this setting",
		noResolver,
	},
}

func noResolver(value string) bool {
	for entry := range strings.SplitSeq(value, ",") {
		if strings.TrimSpace(entry) != "" {
			return false
		}
	}
	return true
}

var evictionPolicy = []string{
	"CELLOBJECTS_LOG_EVICT_BUDGET_MS", "CELLOBJECTS_LOG_EVICT_SUSTAIN_MS",
	"CELLOBJECTS_LOG_EVICT_BACKSTOP_MS", "CELLOBJECTS_LOG_EVICT_QUARANTINE_MS",
}

func (e *Env) CheckNode() error {
	if limit, set, err := outcome.Get(e.Positive("CELLOBJECTS_MAX_REQUEST_BODY_BYTES")); err != nil {
		return err
	} else if set && limit > MaxRequestBodyBytes {
		return fmt.Errorf("CELLOBJECTS_MAX_REQUEST_BODY_BYTES cannot exceed %d", MaxRequestBodyBytes)
	}
	for _, group := range unhonoured {
		for _, name := range group.names {
			if value, set := e.Raw(name); set && !group.none(value) {
				return fmt.Errorf("%s is set, but %s", name, group.why)
			}
		}
	}
	for _, name := range evictionPolicy {
		if _, _, err := outcome.Get(e.Uint(name)); err != nil {
			return err
		}
	}
	return nil
}
