package protocol

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/Cell-Objects/mitosis-go/go/internal/trace"
)

type Module struct {
	Name string
	Body []byte
}

func DeploymentVersion(modules []Module, metadataJSON []byte, assetIndex []byte) string {
	sorted := slices.Clone(modules)
	slices.SortStableFunc(sorted, func(a, b Module) int { return strings.Compare(a.Name, b.Name) })
	digest := sha256.New()
	for _, module := range sorted {
		digest.Write([]byte(module.Name))
		digest.Write([]byte{0})
		digest.Write(module.Body)
	}
	digest.Write(metadataJSON)
	if assetIndex != nil {
		digest.Write([]byte("\x00assets.json\x00"))
		digest.Write(assetIndex)
	}
	return hex.EncodeToString(digest.Sum(nil))[:16]
}

func (m ModuleRef) Verify(body []byte) (err error) {
	if trace.Fleet.On() {
		defer func() {
			traceRefusal("fleet.protocol.module_verify", err, slog.String("module", m.Name), slog.Uint64("bytes", m.Bytes),
				slog.Int("got_bytes", len(body)), slog.String("sha256", m.Sha256))
		}()
	}
	if uint64(len(body)) != m.Bytes {
		return fmt.Errorf("deployment module size mismatch for %s: expected %d, got %d", debug(m.Name), m.Bytes, len(body))
	}
	if (len(m.Sha256) != 16 && len(m.Sha256) != 64) || !lowerHex(m.Sha256) {
		return fmt.Errorf("deployment module %s has an invalid SHA-256 digest", debug(m.Name))
	}
	digest := sha256.Sum256(body)
	if actual := hex.EncodeToString(digest[:]); !strings.HasPrefix(actual, m.Sha256) {
		return fmt.Errorf("deployment module digest mismatch for %s: expected %s, got %s", debug(m.Name), m.Sha256, actual)
	}
	return nil
}
