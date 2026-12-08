package ledger

import (
	"errors"

	"github.com/cockroachdb/pebble"
)

// dbGet copies a value from Pebble's newer Get API, which returns a closer
// that owns the iterator-backed value lifetime.
func dbGet(db *pebble.DB, key []byte) ([]byte, error) {
	value, closer, err := db.Get(key)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, err
	}
	if closer != nil {
		defer closer.Close()
	}
	return append([]byte(nil), value...), nil
}

func isNotFound(err error) bool {
	return errors.Is(err, pebble.ErrNotFound)
}
