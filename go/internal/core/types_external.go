package core

import "strconv"

type HeapId uint64

func NewHeapId(value uint64) HeapId { return HeapId(value) }

func (h HeapId) String() string { return strconv.FormatUint(uint64(h), 10) }
