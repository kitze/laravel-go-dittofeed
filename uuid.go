package dittofeed

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// DeterministicUUID derives a deterministic RFC 4122 version-5-formatted UUID
// from seed using SHA-256. Replaying the same lifecycle event with the same
// seed always yields the identical messageId so Dittofeed deduplicates retries.
func DeterministicUUID(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	h := hex.EncodeToString(sum[:])[:32]
	vByte, _ := strconv.ParseInt(string(h[16]), 16, 64)
	variant := strconv.FormatInt((vByte&0x3)|0x8, 16)
	return h[0:8] + "-" + h[8:12] + "-5" + h[13:16] + "-" + variant + h[17:20] + "-" + h[20:32]
}

// RandomUUID generates a cryptographically random RFC 4122 version-4 UUID.
func RandomUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("dittofeed: crypto/rand failed: " + err.Error())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// MessageIDFor returns DeterministicUUID(seed) when seed is non-empty,
// otherwise falls back to RandomUUID().
func MessageIDFor(seed string) string {
	if s := strings.TrimSpace(seed); s != "" {
		return DeterministicUUID(s)
	}
	return RandomUUID()
}
