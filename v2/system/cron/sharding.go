package cron

import "github.com/cespare/xxhash"

// ShardFor hashes key deterministically into [0, shardCount).
func ShardFor(key string, shardCount uint32) uint32 {
	if shardCount == 0 {
		return 0
	}
	return uint32(xxhash.Sum64String(key) % uint64(shardCount))
}
