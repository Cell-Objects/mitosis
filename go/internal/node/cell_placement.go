package node

import (
	"hash/maphash"
	"strings"
	"sync/atomic"
)

type cellOwners struct {
	seed    maphash.Seed
	entries [16384]atomic.Pointer[cellOwner]
}
type cellOwner struct {
	root string
	app  *appSlot
}

func (c *cellOwners) entry(root string) *atomic.Pointer[cellOwner] {
	return &c.entries[maphash.String(c.seed, root)%uint64(len(c.entries))]
}
func (c *cellOwners) lookup(root string) *appSlot {
	if len(root) > 512 {
		return nil
	}
	if o := c.entry(root).Load(); o != nil && o.root == root {
		return o.app
	}
	return nil
}
func (c *cellOwners) remember(root string, app *appSlot) {
	if len(root) <= 512 {
		c.entry(root).Store(&cellOwner{strings.Clone(root), app})
	}
}
