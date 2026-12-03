package cron

import (
	"sort"
	"strconv"
	"strings"

	"ergo.services/ergo/gen"

	"github.com/buraksezer/consistent"
	"github.com/cespare/xxhash"
)

type hasher struct{}

func (h hasher) Sum64(data []byte) uint64 {
	return xxhash.Sum64(data)
}

type ringMember struct {
	id   string
	node gen.Atom
}

func (m ringMember) String() string {
	return m.id
}

func makeRing(members ...consistent.Member) *consistent.Consistent {
	return consistent.New(members, consistent.Config{
		PartitionCount:    10240,
		ReplicationFactor: 40,
		Load:              1.2,
		Hasher:            hasher{},
	})
}

// ShardFor hashes key deterministically into [0, shardCount).
func ShardFor(key string, shardCount uint32) uint32 {
	if shardCount == 0 {
		return 0
	}
	return uint32(xxhash.Sum64String(key) % uint64(shardCount))
}

func shardToken(shard uint32) []byte {
	return []byte("cron-shard:" + strconv.FormatUint(uint64(shard), 10))
}

func shardOwner(ring *consistent.Consistent, shard uint32) gen.Atom {
	member := ring.LocateKey(shardToken(shard))
	if member == nil {
		return ""
	}
	if tagged, ok := member.(ringMember); ok {
		return tagged.node
	}
	return gen.Atom(member.String())
}

// sessionNodeName extracts the node portion from an owner string formatted as "<nodeName>#<sessionID>".
func sessionNodeName(owner string) gen.Atom {
	node, _, _ := strings.Cut(owner, "#")
	return gen.Atom(node)
}

type consistentRing struct {
	salt        string
	prevMembers map[gen.Atom]ringMember
	ring        *consistent.Consistent
}

func newConsistentRing(salt string) *consistentRing {
	return &consistentRing{
		salt:        salt,
		prevMembers: make(map[gen.Atom]ringMember),
		ring:        makeRing(),
	}
}

// update replaces the active node set derived from live session owners and returns true if membership changed.
func (r *consistentRing) update(activeOwners []string) bool {
	next := make(map[gen.Atom]ringMember, len(activeOwners))
	for _, owner := range activeOwners {
		node := sessionNodeName(owner)
		if node == "" {
			continue
		}
		if _, exists := next[node]; exists {
			continue
		}
		next[node] = ringMember{
			id:   r.salt + ":" + string(node),
			node: node,
		}
	}

	changed := len(next) != len(r.prevMembers)
	if !changed {
		for node := range next {
			if _, ok := r.prevMembers[node]; !ok {
				changed = true
				break
			}
		}
	}
	if !changed {
		return false
	}

	// Apply in deterministic sorted order.
	toRemove := make([]gen.Atom, 0)
	for node := range r.prevMembers {
		if _, ok := next[node]; !ok {
			toRemove = append(toRemove, node)
		}
	}
	sort.Slice(toRemove, func(i, j int) bool { return toRemove[i] < toRemove[j] })
	for _, node := range toRemove {
		r.ring.Remove(r.prevMembers[node].String())
	}

	toAdd := make([]gen.Atom, 0)
	for node := range next {
		if _, ok := r.prevMembers[node]; !ok {
			toAdd = append(toAdd, node)
		}
	}
	sort.Slice(toAdd, func(i, j int) bool { return toAdd[i] < toAdd[j] })
	for _, node := range toAdd {
		r.ring.Add(next[node])
	}

	r.prevMembers = next
	return true
}

func (r *consistentRing) desiredShards(self gen.Atom, shardCount uint32) map[uint32]struct{} {
	desired := make(map[uint32]struct{})
	if len(r.prevMembers) == 0 || self == "" {
		return desired
	}
	if _, ok := r.prevMembers[self]; !ok {
		return desired
	}
	for shard := uint32(0); shard < shardCount; shard++ {
		if shardOwner(r.ring, shard) == self {
			desired[shard] = struct{}{}
		}
	}
	return desired
}
