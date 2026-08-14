package store

import "testing"

// TestAdvisoryLockKeysAreDistinct pins the one property the iota-based block
// declaring them exists to guarantee structurally: a future addition to
// that block that copy-pastes an existing offset instead of continuing the
// sequence would otherwise share a key with an unrelated operation and
// silently make the two mutually exclusive with each other, exactly the gap
// a shared key is supposed to be a deliberate choice, not an accident.
func TestAdvisoryLockKeysAreDistinct(t *testing.T) {
	keys := map[string]int64{
		"lockKeyReaper":               lockKeyReaper,
		"lockKeyPartitionMaintenance": lockKeyPartitionMaintenance,
		"lockKeyRetention":            lockKeyRetention,
		"lockKeyJobRetention":         lockKeyJobRetention,
	}

	seen := make(map[int64]string, len(keys))
	for name, key := range keys {
		if other, ok := seen[key]; ok {
			t.Fatalf("%s and %s share advisory lock key %d", name, other, key)
		}
		seen[key] = name
	}
}
