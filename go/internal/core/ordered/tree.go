package ordered

import (
	"cmp"
	"slices"
)

type tree[K cmp.Ordered, V any] struct {
	root   *node[K, V]
	length int
}

const (
	maxSize   = 64
	minSize   = maxSize / 4
	mergeSize = maxSize * 3 / 4
)

type node[K cmp.Ordered, V any] struct {
	entries    []entry[K, V]
	next       *node[K, V]
	separators []K
	children   []*node[K, V]
}

func (n *node[K, V]) isLeaf() bool { return n.children == nil }

func (n *node[K, V]) size() int {
	if n.isLeaf() {
		return len(n.entries)
	}
	return len(n.children)
}

func (n *node[K, V]) child(key K) int {
	low, high := 0, len(n.separators)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if key < n.separators[middle] {
			high = middle
		} else {
			low = middle + 1
		}
	}
	return low
}

func newTree[K cmp.Ordered, V any](entries []entry[K, V]) *tree[K, V] {
	root := &node[K, V]{children: []*node[K, V]{{entries: entries}}}
	root.splitChild(0)
	return &tree[K, V]{root: root, length: len(entries)}
}

func (t *tree[K, V]) leaf(key K) *node[K, V] {
	n := t.root
	for !n.isLeaf() {
		n = n.children[n.child(key)]
	}
	return n
}

func (t *tree[K, V]) firstLeaf() *node[K, V] {
	n := t.root
	for !n.isLeaf() {
		n = n.children[0]
	}
	return n
}

func (t *tree[K, V]) lastLeaf() *node[K, V] {
	n := t.root
	for !n.isLeaf() {
		n = n.children[len(n.children)-1]
	}
	return n
}

func (t *tree[K, V]) set(key K, value V) (V, bool) {
	n := t.leaf(key)
	i, found := search(n.entries, key)
	if found {
		old := n.entries[i].value
		n.entries[i].value = value
		return old, true
	}
	if len(n.entries) == maxSize {
		t.makeRoom(key)
		n = t.leaf(key)
		i, _ = search(n.entries, key)
	}
	n.entries = slices.Insert(n.entries, i, entry[K, V]{key: key, value: value})
	t.length++
	var zero V
	return zero, false
}

func (t *tree[K, V]) makeRoom(key K) {
	if len(t.root.children) == maxSize {
		t.root = &node[K, V]{children: []*node[K, V]{t.root}}
		t.root.splitChild(0)
	}
	n := t.root
	for !n.isLeaf() {
		i := n.child(key)
		if n.children[i].size() == maxSize {
			n.splitChild(i)
			i = n.child(key)
		}
		n = n.children[i]
	}
}

func (n *node[K, V]) splitChild(i int) {
	left, right := n.children[i], &node[K, V]{}
	var separator K
	if left.isLeaf() {
		half := len(left.entries) / 2
		right.entries = append(make([]entry[K, V], 0, maxSize), left.entries[half:]...)
		clear(left.entries[half:])
		left.entries = left.entries[:half]
		right.next, left.next = left.next, right
		separator = right.entries[0].key
	} else {
		half := len(left.children) / 2
		right.children = append(make([]*node[K, V], 0, maxSize), left.children[half:]...)
		right.separators = append(make([]K, 0, maxSize-1), left.separators[half:]...)
		separator = left.separators[half-1]
		clear(left.children[half:])
		clear(left.separators[half-1:])
		left.children = left.children[:half]
		left.separators = left.separators[:half-1]
	}
	n.children = slices.Insert(n.children, i+1, right)
	n.separators = slices.Insert(n.separators, i, separator)
}

func (t *tree[K, V]) delete(key K) (old V, found bool, inline []entry[K, V]) {
	n := t.leaf(key)
	i, found := search(n.entries, key)
	if !found {
		return old, false, nil
	}
	old = n.entries[i].value
	n.entries = slices.Delete(n.entries, i, i+1)
	t.length--
	if len(n.entries) < minSize {
		t.root.refill(key)
		if len(t.root.children) == 1 {
			t.root = t.root.children[0]
			if t.root.isLeaf() {
				return old, true, t.root.entries
			}
		}
	}
	return old, true, nil
}

func (n *node[K, V]) refill(key K) {
	i := n.child(key)
	if !n.children[i].isLeaf() {
		n.children[i].refill(key)
	}
	if n.children[i].size() < minSize {
		n.joinChildren(max(i-1, 0))
	}
}

func (n *node[K, V]) joinChildren(i int) {
	left, right := n.children[i], n.children[i+1]
	total := left.size() + right.size()
	merge := total <= mergeSize
	if left.isLeaf() {
		if merge {
			left.entries = append(left.entries, right.entries...)
			left.next = right.next
		} else {
			all := slices.Concat(left.entries, right.entries)
			half := total / 2
			left.entries = append(make([]entry[K, V], 0, maxSize), all[:half]...)
			right.entries = append(make([]entry[K, V], 0, maxSize), all[half:]...)
			n.separators[i] = right.entries[0].key
		}
	} else {
		children := slices.Concat(left.children, right.children)
		separators := slices.Concat(left.separators, n.separators[i:i+1], right.separators)
		if merge {
			left.children, left.separators = children, separators
		} else {
			half := total / 2
			left.children, right.children = slices.Clone(children[:half]), slices.Clone(children[half:])
			left.separators, right.separators = slices.Clone(separators[:half-1]), slices.Clone(separators[half:])
			n.separators[i] = separators[half-1]
		}
	}
	if merge {
		n.children = slices.Delete(n.children, i+1, i+2)
		n.separators = slices.Delete(n.separators, i, i+1)
	}
}

func (n *node[K, V]) clone(cloneValue func(V) V, last *node[K, V]) (*node[K, V], *node[K, V]) {
	if n.isLeaf() {
		copied := &node[K, V]{entries: cloneEntries(n.entries, cloneValue)}
		if last != nil {
			last.next = copied
		}
		return copied, copied
	}
	copied := &node[K, V]{
		separators: slices.Clone(n.separators),
		children:   make([]*node[K, V], len(n.children)),
	}
	for i, child := range n.children {
		copied.children[i], last = child.clone(cloneValue, last)
	}
	return copied, last
}

func (n *node[K, V]) ascend(start int, yield func(K, V) bool) {
	for ; n != nil; n = n.next {
		for i := start; i < len(n.entries); i++ {
			if !yield(n.entries[i].key, n.entries[i].value) {
				return
			}
		}
		start = 0
	}
}

func (n *node[K, V]) backward(yield func(K, V) bool) bool {
	for i := len(n.entries) - 1; i >= 0; i-- {
		if !yield(n.entries[i].key, n.entries[i].value) {
			return false
		}
	}
	for i := len(n.children) - 1; i >= 0; i-- {
		if !n.children[i].backward(yield) {
			return false
		}
	}
	return true
}
