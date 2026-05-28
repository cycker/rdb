//go:build !cgo

package bucket

// Pure-Go implementation of GetBucket for builds with CGO_ENABLED=0.
// Matches the FNV-1a 32-bit hash logic in bucket.go (C implementation).

const Total = 420000

var (
	fnv32Init  = uint32(0x84222325) // lower 32 bits of FNV_64_INIT
	fnv32Prime = uint32(0x1b3)      // lower 32 bits of FNV_64_PRIME
)

// GetBucket 获得 key的bucket 未考虑hashtag
func GetBucket(keyStr string) uint32 {
	key := []byte(keyStr)
	hash := fnv32Init
	for _, b := range key {
		hash ^= uint32(b)
		hash *= fnv32Prime
	}
	return hash % Total
}
