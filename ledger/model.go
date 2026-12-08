// Package ledger implements a sharded, Pebble-backed ledger with durable,
// named audit freeze views.
//
// Each shard is an independent Pebble database. A cross-shard transfer is
// recorded as one atomic Pebble batch in each participating shard. A named
// freeze is a pair (or, more generally, one per shard) of Pebble checkpoints
// taken at a transfer-quiescent barrier and published through a small manifest.
// Checkpoints are immutable and survive process exit and restart. Deleting a
// freeze removes only its checkpoint directory and manifest; the active
// shards and every other freeze remain untouched.
//
// The package also implements order pre-authorization (Authorize): a positive
// amount of the payer's balance is reserved in a durable order aggregate
// without changing the book balance, and AvailableBalance excludes all active
// reservations. Capture applies one order-unique debit as two durable legs
// across the payer and payee shards, atomically decreasing the payer balance
// and the order's remaining reserve while crediting the payee. Release clears
// an order's remaining reservation and closes it; a fully captured order
// closes automatically. Order and debit identifiers are idempotency keys
// with explicit conflict errors, and interrupted captures are reconciled at
// open and at every freeze barrier using the same two-leg recovery as
// transfers. Freeze views expose point-in-time Balance, AvailableBalance and
// OrderStatus queries over their checkpoints.
//
// Sweep implements an all-or-nothing daily collection: the available balances
// of several source accounts spread over at least two shards are moved into one
// destination account on another shard under a caller-supplied unique sweep ID.
// Each participating shard commits one atomic batch holding its balance changes
// and one durable sweep leg (key "g/<id>"), so the sweep's recovery group has one
// leg per participating shard. The sweep ID is an idempotency key with explicit
// conflict errors when the source set or destination changes; resending the
// identical request returns the original SweepRecord even after balances move.
// Reconciliation at open, freeze barriers and migration cutovers keeps a group
// only when every leg is durable, committed and mutually consistent, reversing
// every committed leg of any other group, so an interrupted sweep either fully
// applies or leaves no debit and no credit, and a resend applies exactly once.
package ledger

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var (
	// ErrClosed is returned when an operation is attempted after the Ledger
	// has been closed.
	ErrClosed = errors.New("ledger: ledger is closed")

	// ErrInvalidName is returned when a freeze name is empty or unsafe.
	ErrInvalidName = errors.New("ledger: invalid freeze name")

	// ErrFreezeExists is returned when creating a freeze whose name already
	// has a durable manifest.
	ErrFreezeExists = errors.New("ledger: freeze already exists")

	// ErrFreezeNotFound is returned when a named freeze does not exist.
	ErrFreezeNotFound = errors.New("ledger: freeze not found")

	// ErrInsufficientFunds is returned by a transfer or debit when the source
	// account does not have enough balance.
	ErrInsufficientFunds = errors.New("ledger: insufficient funds")

	// ErrAccountExists is returned when creating an account that already exists.
	ErrAccountExists = errors.New("ledger: account already exists")

	// ErrTransferNotFound is returned when a transfer identifier is not present
	// in a freeze or the active ledger in a complete state.
	ErrTransferNotFound = errors.New("ledger: transfer not found")

	// ErrInvalidRequest is returned for malformed ledger requests.
	ErrInvalidRequest = errors.New("ledger: invalid request")
)

const (
	accountKeyPrefix  = "a/"
	transferKeyPrefix = "x/"

	transferStateCommitted = "committed"
	transferStateAborted   = "aborted"

	freezeManifestVersion = 1
	freezeManifestName    = "freeze.json"
)

// ShardID identifies one Pebble shard.
type ShardID int

// AccountRef identifies an account within one shard.
type AccountRef struct {
	Shard   ShardID
	Account string
}

// TransferRequest describes a value movement between two accounts in
// possibly different shards.
type TransferRequest struct {
	// ID is optional. When empty, a globally unique identifier is generated.
	// Supplying an ID makes the operation idempotent: a repeated request with
	// the same ID and equivalent fields returns the committed transfer.
	ID string

	From   AccountRef
	To     AccountRef
	Amount int64

	// Memo is persisted in the transfer records and is available to audit
	// readers. It is not interpreted by the ledger.
	Memo []byte
}

// TransferRecord is the externally visible, fully applied transfer.
type TransferRecord struct {
	ID          string    `json:"id"`
	Sequence    uint64    `json:"sequence"`
	FromShard   int       `json:"from_shard"`
	FromAccount string    `json:"from_account"`
	ToShard     int       `json:"to_shard"`
	ToAccount   string    `json:"to_account"`
	Amount      int64     `json:"amount"`
	Memo        []byte    `json:"memo,omitempty"`
	State       string    `json:"state"`
	CommittedAt time.Time `json:"committed_at"`
}

// TransferStatus describes the recovered state of a transfer identifier.
type TransferStatus struct {
	ID     string
	State  string
	Record *TransferRecord
	Legs   map[int]*TransferLeg
}

// TransferLeg is the per-shard durable record written in one Pebble batch
// together with that shard's balance update.
type TransferLeg struct {
	ID           string `json:"id"`
	Sequence     uint64 `json:"sequence"`
	Role         string `json:"role"` // "source" or "destination"
	Shard        int    `json:"shard"`
	Account      string `json:"account"`
	OtherShard   int    `json:"other_shard"`
	OtherAccount string `json:"other_account"`
	Amount       int64  `json:"amount"`
	// Delta is the balance change applied in this shard's commit batch:
	// -Amount for the source and +Amount for the destination.
	Delta     int64     `json:"delta"`
	Memo      []byte    `json:"memo,omitempty"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
	Reason    string    `json:"reason,omitempty"`
}

// FreezeInfo is metadata for a persisted named freeze.
type FreezeInfo struct {
	Name       string    `json:"name"`
	CreatedAt  time.Time `json:"created_at"`
	ShardCount int       `json:"shard_count"`
	Path       string    `json:"path"`
}

type freezeShardManifest struct {
	Index int    `json:"index"`
	Path  string `json:"path"`
}

type freezeManifest struct {
	Version    int                   `json:"version"`
	Name       string                `json:"name"`
	CreatedAt  time.Time             `json:"created_at"`
	ShardCount int                   `json:"shard_count"`
	Shards     []freezeShardManifest `json:"shards"`
	Protocol   string                `json:"protocol"`
}

func accountKey(account string) []byte {
	return []byte(accountKeyPrefix + account)
}

func transferKey(id string) []byte {
	return []byte(transferKeyPrefix + id)
}

func prefixEnd(prefix []byte) []byte {
	end := append([]byte(nil), prefix...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 0xff {
			end[i]++
			return end
		}
	}
	// The prefix consists entirely of 0xff bytes; there is no exclusive upper
	// bound in the same byte space. The ledgers never use such a prefix.
	return nil
}

func encodeBalance(value int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(value))
	return buf[:]
}

func decodeBalance(value []byte) (int64, error) {
	if len(value) != 8 {
		return 0, fmt.Errorf("ledger: invalid encoded balance length %d", len(value))
	}
	return int64(binary.BigEndian.Uint64(value)), nil
}

func encodeJSON(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("ledger: encode record: %w", err)
	}
	return b, nil
}

func decodeJSON[T any](b []byte) (*T, error) {
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("ledger: decode record: %w", err)
	}
	return &v, nil
}

func validateFreezeName(name string) error {
	if name == "" {
		return fmt.Errorf("%w: empty name", ErrInvalidName)
	}
	if len(name) > 128 {
		return fmt.Errorf("%w: name longer than 128 bytes", ErrInvalidName)
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%w: reserved name", ErrInvalidName)
	}
	for _, r := range name {
		switch r {
		case '/', '\\', 0:
			return fmt.Errorf("%w: name contains a path separator", ErrInvalidName)
		}
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: name contains a control character", ErrInvalidName)
		}
	}
	return nil
}

func freezeDirectoryName(name string) string {
	// Raw URL-safe base64 keeps arbitrary valid Unicode names out of the
	// filesystem namespace while freeze.json retains the exact requested name.
	return "freeze-" + base64.RawURLEncoding.EncodeToString([]byte(name))
}
