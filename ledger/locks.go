package ledger

import (
	"sort"
	"strconv"
	"sync"
)

// keyedLocks provides coarse-grained but deterministic locks for individual
// ledger accounts. Lock keys are ordered before acquisition so that transfers
// between the same two accounts in opposite directions cannot deadlock.
type keyedLocks struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newKeyedLocks() *keyedLocks {
	return &keyedLocks{locks: make(map[string]*sync.Mutex)}
}

// Lock acquires all named account locks and returns an unlock function.
// Duplicate keys are acquired only once.
func (k *keyedLocks) Lock(keys ...string) func() {
	unique := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		unique = append(unique, key)
	}
	sort.Strings(unique)

	acquired := make([]*sync.Mutex, 0, len(unique))
	k.mu.Lock()
	for _, key := range unique {
		mu := k.locks[key]
		if mu == nil {
			mu = &sync.Mutex{}
			k.locks[key] = mu
		}
		acquired = append(acquired, mu)
	}
	k.mu.Unlock()

	for _, mu := range acquired {
		mu.Lock()
	}
	return func() {
		for i := len(acquired) - 1; i >= 0; i-- {
			acquired[i].Unlock()
		}
	}
}

func accountLockKey(shard int, account string) string {
	// A NUL separates the shard number from the account identifier even when
	// account names contain punctuation or path-like characters.
	return strconv.Itoa(shard) + "\x00" + account
}
