package kv

import (
	"strconv"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/core/arith"
)

const ReservedClass = "__KvNamespace"

const (
	MaxKeyBytes   = 512
	MaxValueBytes = 25 * 1024 * 1024
)

const MaxInlineValueBytes = 1024 * 1024

const MaxMetadataBytes = 1024

const MinExpirationTTLMs int64 = 60_000

const MaxBulkKeys = 100

const MaxListLimit = 1000

type BlobRef struct {
	v2     bool
	epoch  uint64
	digest string
}

type BlobRefError uint8

const (
	BlobRefShape BlobRefError = iota + 1
	BlobRefVersion
	BlobRefEpoch
	BlobRefDigest
)

func (e BlobRefError) Error() string {
	switch e {
	case BlobRefShape:
		return "the KV blob reference has an invalid shape"
	case BlobRefVersion:
		return "the KV blob reference has an unknown version"
	case BlobRefEpoch:
		return "the KV blob reference has an invalid epoch"
	case BlobRefDigest:
		return "the KV blob reference has an invalid digest"
	default:
		return "the KV blob reference is invalid"
	}
}

func ParseBlobRef(reference string) (BlobRef, error) {
	if !strings.Contains(reference, ":") {
		if !validBlobDigest(reference) {
			return BlobRef{}, BlobRefDigest
		}
		return BlobRef{digest: reference}, nil
	}
	parts := strings.Split(reference, ":")
	if len(parts) > 3 {
		return BlobRef{}, BlobRefShape
	}
	if parts[0] != "v2" {
		return BlobRef{}, BlobRefVersion
	}
	if len(parts) < 3 {
		return BlobRef{}, BlobRefShape
	}
	return blobRefFromParts(parts[1], parts[2])
}

func NewBlobRefV2(epoch uint64, digest string) (BlobRef, error) {
	if epoch == 0 {
		return BlobRef{}, BlobRefEpoch
	}
	if !validBlobDigest(digest) {
		return BlobRef{}, BlobRefDigest
	}
	return BlobRef{v2: true, epoch: epoch, digest: digest}, nil
}

func ParseBlobObjectSuffix(suffix string) (BlobRef, error) {
	parts := strings.Split(suffix, "/")
	if len(parts) != 2 {
		return BlobRef{}, BlobRefShape
	}
	return blobRefFromParts(parts[0], parts[1])
}

func blobRefFromParts(epochText, digest string) (BlobRef, error) {
	epoch, ok := parseBlobEpoch(epochText)
	if !ok {
		return BlobRef{}, BlobRefEpoch
	}
	if !validBlobDigest(digest) {
		return BlobRef{}, BlobRefDigest
	}
	return BlobRef{v2: true, epoch: epoch, digest: digest}, nil
}

func (b BlobRef) Digest() string { return b.digest }

func (b BlobRef) Epoch() (epoch uint64, ok bool) {
	if !b.v2 {
		return 0, false
	}
	return b.epoch, true
}

func (b BlobRef) Encode() string {
	if !b.v2 {
		return b.digest
	}
	return "v2:e" + strconv.FormatUint(b.epoch, 10) + ":" + b.digest
}

func (b BlobRef) ObjectKey(cell string) string {
	if !b.v2 {
		return "kv/blobs/" + cell + "/" + b.digest
	}
	return "kv/blobs-v2/" + cell + "/e" + strconv.FormatUint(b.epoch, 10) + "/" + b.digest
}

func BlobV2ObjectPrefix(cell string) string {
	return "kv/blobs-v2/" + cell + "/"
}

func (b BlobRef) ReadableBy(activationEpoch uint64) bool {
	return !b.v2 || b.epoch <= activationEpoch
}

func (b BlobRef) WritableBy(activationEpoch uint64) bool {
	return b.v2 && b.epoch == activationEpoch
}

func (b BlobRef) CollectableBy(collectorEpoch uint64) bool {
	return b.v2 && b.epoch <= collectorEpoch
}

func validBlobDigest(digest string) bool {
	if len(digest) != 64 {
		return false
	}
	for i := 0; i < len(digest); i++ {
		b := digest[i]
		if !arith.IsASCIIDigit(b) && (b < 'a' || b > 'f') {
			return false
		}
	}
	return true
}

func parseBlobEpoch(epoch string) (uint64, bool) {
	digits, ok := strings.CutPrefix(epoch, "e")
	if !ok || digits == "" || digits[0] == '0' {
		return 0, false
	}
	value, ok := arith.ParseRustU64(digits)
	if !ok || value == 0 {
		return 0, false
	}
	return value, true
}

const Shards uint32 = 1

func ShardOf(key string, shards uint32) uint32 {
	const (
		offset uint64 = 0xcbf2_9ce4_8422_2325
		prime  uint64 = 0x0000_0100_0000_01b3
	)
	hash := offset
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= prime
	}
	return uint32(hash % uint64(max(shards, 1)))
}

func CellName(namespaceID string, shard uint32) string {
	return namespaceID + "/" + strconv.FormatUint(uint64(shard), 10)
}

func ListLimit(requested *int64) int {
	if requested != nil && *requested > 0 {
		return int(min(*requested, MaxListLimit))
	}
	return MaxListLimit
}
