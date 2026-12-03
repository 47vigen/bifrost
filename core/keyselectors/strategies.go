package keyselectors

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// recentStartWindow is how far back the load signal of the least-used and p2c selectors looks.
const recentStartWindow = 60 * time.Second

const recentStartBuckets = int64(recentStartWindow / time.Second)

type recentStartBucket struct {
	sec int64
	n   int
}

var (
	errNoKeysAvailable = errors.New("no keys available")

	// Test seams.
	now  = time.Now
	intn = rand.IntN

	// Package-level counters survive provider config reloads.
	recentStartsMu    sync.Mutex
	recentStartsByKey = map[string]*[recentStartBuckets]recentStartBucket{}

	priorityCursors   providerCursors
	roundRobinCursors providerCursors
)

type providerCursors struct {
	m sync.Map // schemas.ModelProvider -> *atomic.Uint64
}

func (c *providerCursors) next(provider schemas.ModelProvider) uint64 {
	if v, ok := c.m.Load(provider); ok {
		return v.(*atomic.Uint64).Add(1) - 1
	}
	actual, _ := c.m.LoadOrStore(provider, &atomic.Uint64{})
	return actual.(*atomic.Uint64).Add(1) - 1
}

// RecordStart counts one request started on keyID in the current one-second bucket.
func RecordStart(keyID string) {
	recordStartAt(keyID, now())
}

func recordStartAt(keyID string, at time.Time) {
	if keyID == "" {
		return
	}
	sec := at.Unix()
	idx := sec % recentStartBuckets
	if idx < 0 {
		idx += recentStartBuckets
	}
	recentStartsMu.Lock()
	b := recentStartsByKey[keyID]
	if b == nil {
		b = new([recentStartBuckets]recentStartBucket)
		recentStartsByKey[keyID] = b
	}
	slot := &b[idx]
	if slot.sec != sec {
		*slot = recentStartBucket{sec: sec}
	}
	slot.n++
	recentStartsMu.Unlock()
}

// recentStarts returns the number of requests started on keyID within recentStartWindow before at.
func recentStarts(keyID string, at time.Time) int {
	if keyID == "" {
		return 0
	}
	sec := at.Unix()
	recentStartsMu.Lock()
	b := recentStartsByKey[keyID]
	if b == nil {
		recentStartsMu.Unlock()
		return 0
	}
	n := 0
	for _, slot := range b {
		if d := sec - slot.sec; d >= 0 && d < recentStartBuckets {
			n += slot.n
		}
	}
	recentStartsMu.Unlock()
	return n
}

// ForStrategy returns the selector for a key_selection value: "priority", "round-robin", "p2c",
// "least-used". Anything else (including "" and "random") returns nil, false.
func ForStrategy(name string) (schemas.KeySelector, bool) {
	switch name {
	case "priority":
		return prioritySelector, true
	case "round-robin":
		return roundRobinSelector, true
	case "p2c":
		return p2cSelector, true
	case "least-used":
		return leastUsedSelector, true
	default:
		return nil, false
	}
}

// NeedsStarts reports whether the strategy reads per-key start counts.
func NeedsStarts(name string) bool {
	return name == "p2c" || name == "least-used"
}

func sortKeyIndicesByID(keys []schemas.Key, idx []int) {
	if len(idx) <= 32 {
		for i := 1; i < len(idx); i++ {
			v := idx[i]
			id := keys[v].ID
			j := i - 1
			for j >= 0 && keys[idx[j]].ID > id {
				idx[j+1] = idx[j]
				j--
			}
			idx[j+1] = v
		}
		return
	}
	slices.SortFunc(idx, func(a, b int) int {
		return cmp.Compare(keys[a].ID, keys[b].ID)
	})
}

func prioritySelector(_ *schemas.BifrostContext, keys []schemas.Key, provider schemas.ModelProvider, _ string) (schemas.Key, error) {
	if len(keys) == 0 {
		return schemas.Key{}, errNoKeysAvailable
	}
	if len(keys) == 1 {
		return keys[0], nil
	}

	var stackBuf [32]int
	top := stackBuf[:0]
	if len(keys) > len(stackBuf) {
		top = make([]int, 0, len(keys))
	}

	maxW := -1.0
	for i := range keys {
		w := usableWeight(keys[i].Weight)
		if w > maxW {
			maxW = w
			top = top[:0]
			top = append(top, i)
		} else if w == maxW {
			top = append(top, i)
		}
	}
	if len(top) == 1 {
		return keys[top[0]], nil
	}

	sortKeyIndicesByID(keys, top)
	pos := int(priorityCursors.next(provider) % uint64(len(top)))
	return keys[top[pos]], nil
}

func roundRobinSelector(_ *schemas.BifrostContext, keys []schemas.Key, provider schemas.ModelProvider, _ string) (schemas.Key, error) {
	if len(keys) == 0 {
		return schemas.Key{}, errNoKeysAvailable
	}
	if len(keys) == 1 {
		return keys[0], nil
	}

	var stackBuf [32]int
	order := stackBuf[:0]
	if len(keys) > len(stackBuf) {
		order = make([]int, 0, len(keys))
	}
	for i := range keys {
		order = append(order, i)
	}

	sortKeyIndicesByID(keys, order)
	pos := int(roundRobinCursors.next(provider) % uint64(len(order)))
	return keys[order[pos]], nil
}

func p2cSelector(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
	if len(keys) == 0 {
		return schemas.Key{}, errNoKeysAvailable
	}
	if len(keys) == 1 {
		return keys[0], nil
	}

	i, j := intn(len(keys)), intn(len(keys))
	for j == i {
		j = intn(len(keys))
	}

	t := now()
	ni := recentStarts(keys[i].ID, t)
	nj := recentStarts(keys[j].ID, t)
	if nj < ni || (nj == ni && keys[j].ID < keys[i].ID) {
		return keys[j], nil
	}
	return keys[i], nil
}

func leastUsedSelector(_ *schemas.BifrostContext, keys []schemas.Key, _ schemas.ModelProvider, _ string) (schemas.Key, error) {
	if len(keys) == 0 {
		return schemas.Key{}, errNoKeysAvailable
	}
	if len(keys) == 1 {
		return keys[0], nil
	}

	t := now()
	best := 0
	bestN := recentStarts(keys[0].ID, t)
	for i := 1; i < len(keys); i++ {
		n := recentStarts(keys[i].ID, t)
		if n < bestN || (n == bestN && keys[i].ID < keys[best].ID) {
			best, bestN = i, n
		}
	}
	return keys[best], nil
}
