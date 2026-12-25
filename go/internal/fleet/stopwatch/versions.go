package stopwatch

import (
	"strconv"

	"github.com/Cell-Objects/mitosis-go/go/internal/fleet/place"
)

func HolderVersion(holder string, writer place.Writer, expiresMs uint64) Version {
	name := strconv.Quote(holder)
	dead := expiresMs == 0
	if writer.IsZero() {
		return Version{text: name + "/e" + strconv.FormatUint(expiresMs, 10), dead: dead}
	}
	return Version{text: name + "/w" + writer.Run.String() + "/" + strconv.FormatUint(writer.Seq, 10), dead: dead}
}

func ClaimVersion(claimant string, claimedMs uint64, writer place.Writer) Version {
	text := strconv.Quote(claimant) + "/c" + strconv.FormatUint(claimedMs, 10)
	if session, ok := place.ParseSession(claimant); ok && writer.Run == session.Run() {
		text += "/s" + strconv.FormatUint(writer.Seq, 10)
	}
	return Version{text: text}
}

func StoredVersion(token string) Version {
	return Version{text: "t" + strconv.Quote(token)}
}
