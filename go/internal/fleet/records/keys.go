package records

import "strings"

const (
	NodeLeasePrefix   = "nodes/"
	CapacitySampleKey = "fleet/capacity-v1.json"
)

func OwnerKey(cell string) string { return "cells/" + cell + "/own.json" }

func CellLTXPrefix(cell string) string { return "cells/" + cell + "/ltx" }

func NodeLeaseKey(node string) string { return NodeLeasePrefix + node + ".json" }

func NodeFromLeaseKey(key string) (node string, ok bool) {
	rest, found := strings.CutPrefix(key, NodeLeasePrefix)
	if !found {
		return "", false
	}
	node, found = strings.CutSuffix(rest, ".json")
	return node, found && node != ""
}
