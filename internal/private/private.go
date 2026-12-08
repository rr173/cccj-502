// Package private provides hooks for packages that need intimacy with Pebble,
// such as the metamorphic tests. It is a small standalone package so internal
// packages do not need to import the root pebble package.
package private

import (
	"github.com/cockroachdb/pebble/internal/base"
	"github.com/cockroachdb/pebble/internal/keyspan"
)

// BatchSort is set by the pebble package's init function.
var BatchSort func(interface{}) (
	points base.InternalIterator,
	rangeDels keyspan.FragmentIterator,
	rangeKeys keyspan.FragmentIterator,
)
