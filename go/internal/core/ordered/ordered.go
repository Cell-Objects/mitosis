package ordered

import (
	"cmp"
	"iter"
	"slices"
)

type entry[K cmp.Ordered, V any] struct {
	value V
	key   K
}

func search[K cmp.Ordered, V any](entries []entry[K, V], key K) (int, bool) {
	low, high := 0, len(entries)
	for low < high {
		middle := int(uint(low+high) >> 1)
		if entries[middle].key < key {
			low = middle + 1
		} else {
			high = middle
		}
	}
	return low, low < len(entries) && entries[low].key == key
}

func cloneEntries[K cmp.Ordered, V any](entries []entry[K, V], cloneValue func(V) V) []entry[K, V] {
	copied := make([]entry[K, V], len(entries))
	for i, e := range entries {
		if cloneValue != nil {
			e.value = cloneValue(e.value)
		}
		copied[i] = e
	}
	return copied
}

type OrderedMap[K cmp.Ordered, V any] struct {
	entries []entry[K, V]
	tree    *tree[K, V]
}

func (m *OrderedMap[K, V]) find(key K) *entry[K, V] {
	entries := m.entries
	if m.tree != nil {
		entries = m.tree.leaf(key).entries
	}
	if i, found := search(entries, key); found {
		return &entries[i]
	}
	return nil
}

func (m *OrderedMap[K, V]) Get(key K) (V, bool) {
	if e := m.find(key); e != nil {
		return e.value, true
	}
	var zero V
	return zero, false
}

func (m *OrderedMap[K, V]) Has(key K) bool { return m.find(key) != nil }

func (m *OrderedMap[K, V]) Set(key K, value V) (V, bool) {
	if m.tree != nil {
		return m.tree.set(key, value)
	}
	i, found := search(m.entries, key)
	if found {
		old := m.entries[i].value
		m.entries[i].value = value
		return old, true
	}
	if len(m.entries) == maxSize {
		m.tree, m.entries = newTree(m.entries), nil
		return m.tree.set(key, value)
	}
	m.entries = slices.Insert(m.entries, i, entry[K, V]{key: key, value: value})
	var zero V
	return zero, false
}

func (m *OrderedMap[K, V]) Delete(key K) (V, bool) {
	if m.tree != nil {
		old, found, inline := m.tree.delete(key)
		if inline != nil {
			m.tree, m.entries = nil, inline
		}
		return old, found
	}
	i, found := search(m.entries, key)
	if !found {
		var zero V
		return zero, false
	}
	old := m.entries[i].value
	m.entries = slices.Delete(m.entries, i, i+1)
	return old, true
}

func (m *OrderedMap[K, V]) Len() int {
	if m.tree != nil {
		return m.tree.length
	}
	return len(m.entries)
}

func (m *OrderedMap[K, V]) First() (K, V, bool) {
	entries, _ := m.firstLeaf()
	if len(entries) == 0 {
		var k K
		var v V
		return k, v, false
	}
	return entries[0].key, entries[0].value, true
}

func (m *OrderedMap[K, V]) Last() (K, V, bool) {
	entries := m.entries
	if m.tree != nil {
		entries = m.tree.lastLeaf().entries
	}
	if len(entries) == 0 {
		var k K
		var v V
		return k, v, false
	}
	e := entries[len(entries)-1]
	return e.key, e.value, true
}

func (m *OrderedMap[K, V]) Range() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if m.tree != nil {
			m.tree.firstLeaf().ascend(0, yield)
			return
		}
		m.ascendInline(0, yield)
	}
}

func (m *OrderedMap[K, V]) RangeFrom(key K) iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if m.tree != nil {
			leaf := m.tree.leaf(key)
			start, _ := search(leaf.entries, key)
			leaf.ascend(start, yield)
			return
		}
		start, _ := search(m.entries, key)
		m.ascendInline(start, yield)
	}
}

func (m *OrderedMap[K, V]) ascendInline(start int, yield func(K, V) bool) {
	for i := start; i < len(m.entries); i++ {
		if !yield(m.entries[i].key, m.entries[i].value) {
			return
		}
	}
}

func (m *OrderedMap[K, V]) Backward() iter.Seq2[K, V] {
	return func(yield func(K, V) bool) {
		if m.tree != nil {
			m.tree.root.backward(yield)
			return
		}
		for i := len(m.entries) - 1; i >= 0; i-- {
			if !yield(m.entries[i].key, m.entries[i].value) {
				return
			}
		}
	}
}

func (m *OrderedMap[K, V]) Keys() []K {
	keys := make([]K, 0, m.Len())
	for key := range m.Range() {
		keys = append(keys, key)
	}
	return keys
}

func (m *OrderedMap[K, V]) Clone(cloneValue func(V) V) OrderedMap[K, V] {
	if m.tree != nil {
		root, _ := m.tree.root.clone(cloneValue, nil)
		return OrderedMap[K, V]{tree: &tree[K, V]{root: root, length: m.tree.length}}
	}
	if len(m.entries) == 0 {
		return OrderedMap[K, V]{}
	}
	return OrderedMap[K, V]{entries: cloneEntries(m.entries, cloneValue)}
}

func (m *OrderedMap[K, V]) EqualFunc(other *OrderedMap[K, V], equal func(a, b V) bool) bool {
	if m.Len() != other.Len() {
		return false
	}
	left, leftNext := m.firstLeaf()
	right, rightNext := other.firstLeaf()
	for range m.Len() {
		if len(left) == 0 {
			left, leftNext = leftNext.entries, leftNext.next
		}
		if len(right) == 0 {
			right, rightNext = rightNext.entries, rightNext.next
		}
		if left[0].key != right[0].key || !equal(left[0].value, right[0].value) {
			return false
		}
		left, right = left[1:], right[1:]
	}
	return true
}

func (m *OrderedMap[K, V]) firstLeaf() ([]entry[K, V], *node[K, V]) {
	if m.tree == nil {
		return m.entries, nil
	}
	leaf := m.tree.firstLeaf()
	return leaf.entries, leaf.next
}

type OrderedSet[K cmp.Ordered] struct {
	keys OrderedMap[K, struct{}]
}

func (s *OrderedSet[K]) Insert(key K) bool {
	_, present := s.keys.Set(key, struct{}{})
	return !present
}

func (s *OrderedSet[K]) Has(key K) bool { return s.keys.Has(key) }

func (s *OrderedSet[K]) Delete(key K) bool {
	_, present := s.keys.Delete(key)
	return present
}

func (s *OrderedSet[K]) Len() int { return s.keys.Len() }

func (s *OrderedSet[K]) First() (K, bool) {
	key, _, ok := s.keys.First()
	return key, ok
}

func (s *OrderedSet[K]) Last() (K, bool) {
	key, _, ok := s.keys.Last()
	return key, ok
}

func (s *OrderedSet[K]) Range() iter.Seq[K] { return keysOf(s.keys.Range()) }

func (s *OrderedSet[K]) RangeFrom(key K) iter.Seq[K] { return keysOf(s.keys.RangeFrom(key)) }

func keysOf[K cmp.Ordered](entries iter.Seq2[K, struct{}]) iter.Seq[K] {
	return func(yield func(K) bool) {
		entries(func(key K, _ struct{}) bool { return yield(key) })
	}
}

func (s *OrderedSet[K]) Keys() []K {
	if s.Len() == 0 {
		return nil
	}
	return s.keys.Keys()
}

func (s *OrderedSet[K]) Clone() OrderedSet[K] {
	return OrderedSet[K]{keys: s.keys.Clone(nil)}
}

func (s *OrderedSet[K]) Equal(other *OrderedSet[K]) bool {
	return s.keys.EqualFunc(&other.keys, func(_, _ struct{}) bool { return true })
}
