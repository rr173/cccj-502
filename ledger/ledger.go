package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Config configures a sharded ledger.
type Config struct {
	// FS is the filesystem used by both the active Pebble shards and the
	// durable freeze directories. When nil, the operating-system filesystem
	// is used.
	FS vfs.FS

	// ShardCount is the number of Pebble shards. Zero defaults to two, which
	// is the smallest configuration supporting a cross-shard transfer.
	ShardCount int

	// NewDBOptions is called once for each active shard and once for each
	// checkpoint opened as a read-only freeze. It may be used to install
	// caches, event listeners, small memtables, or other Pebble options.
	// The returned options must be independent for each call.
	NewDBOptions func(shard int) *pebble.Options

	// Logger receives Pebble log output. When nil and NewDBOptions does not
	// supply a logger, ledger uses a discard logger so successful tests and
	// services do not inherit Pebble's default stderr logger.
	Logger pebble.Logger
}

// Ledger is a set of independently managed Pebble shards plus a durable
// registry of named audit freeze views.
type Ledger struct {
	cfg        Config
	fs         vfs.FS
	root       string
	shardRoot  string
	freezeRoot string

	shardDirs []string
	shards    []*pebble.DB

	accountLocks *keyedLocks

	// gate serializes the commit phases of cross-shard transfers with freeze
	// barrier creation. Ordinary account writes do not take this gate; Pebble
	// checkpoints also do not block normal Pebble writes.
	gate sync.RWMutex

	// freezeMu serializes name publication and deletion.
	freezeMu sync.Mutex

	sessionMu sync.Mutex
	sessions  map[string]*freezeSession
	// closing tracks sessions whose last handle is closing. A new opener for
	// the same name waits for the old Pebble directory locks to be released.
	closing map[string]chan struct{}

	sequence atomic.Uint64
	closed   atomic.Bool
}

// ledgerLogger keeps ordinary Pebble logs quiet. Pebble reports commit-pipeline
// failures through Fatalf and expects the logger to terminate the process;
// panicking preserves that fail-fast behavior inside an embedded library and
// lets tests recover the simulated crash.
type ledgerLogger struct{}

func (ledgerLogger) Infof(string, ...any)  {}
func (ledgerLogger) Errorf(string, ...any) {}
func (ledgerLogger) Fatalf(format string, args ...any) {
	panic(fmt.Sprintf("ledger: pebble fatal error: "+format, args...))
}

// Open opens or creates a sharded ledger rooted at root. The directory layout
// is:
//
//	root/
//	  shards/shard-00/...
//	  shards/shard-01/...
//	  freezes/freeze-<encoded-name>/freeze.json and shard-XX checkpoints
//
// On open, recovery reconciles transfers whose two shard commit batches were
// not both durable. Pebble itself also recovers each shard WAL and tolerates
// a partial trailing record in the newest WAL.
func Open(root string, cfg *Config) (*Ledger, error) {
	resolved := Config{}
	if cfg != nil {
		resolved = *cfg
	}
	fs := resolved.FS
	if fs == nil {
		fs = vfs.Default
	}
	shardCount := resolved.ShardCount
	if shardCount == 0 {
		shardCount = 2
	}
	if shardCount < 2 {
		return nil, fmt.Errorf("%w: ShardCount must be at least 2", ErrInvalidRequest)
	}
	if root == "" {
		return nil, fmt.Errorf("%w: root is empty", ErrInvalidRequest)
	}

	if err := fs.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create root %q: %w", root, err)
	}
	shardRoot := fs.PathJoin(root, "shards")
	freezeRoot := fs.PathJoin(root, "freezes")
	if err := fs.MkdirAll(shardRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create shard root: %w", err)
	}
	if err := fs.MkdirAll(freezeRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create freeze root: %w", err)
	}

	l := &Ledger{
		cfg:          resolved,
		fs:           fs,
		root:         root,
		shardRoot:    shardRoot,
		freezeRoot:   freezeRoot,
		shardDirs:    make([]string, shardCount),
		shards:       make([]*pebble.DB, 0, shardCount),
		accountLocks: newKeyedLocks(),
		sessions:     make(map[string]*freezeSession),
		closing:      make(map[string]chan struct{}),
	}

	opened := make([]*pebble.DB, 0, shardCount)
	for i := 0; i < shardCount; i++ {
		dir := fs.PathJoin(shardRoot, fmt.Sprintf("shard-%02d", i))
		l.shardDirs[i] = dir
		opts := l.optionsForShard(i, false)
		db, err := pebble.Open(dir, opts)
		if err != nil {
			for _, openedDB := range opened {
				_ = openedDB.Close()
			}
			return nil, fmt.Errorf("ledger: open shard %d at %q: %w", i, dir, err)
		}
		opened = append(opened, db)
		l.shards = append(l.shards, db)
	}

	// Reconcile any interrupted transfer or order capture before accepting
	// new operations or creating a freeze barrier.
	if err := l.reconcileTransfers(context.Background()); err != nil {
		for _, db := range l.shards {
			_ = db.Close()
		}
		return nil, err
	}
	if err := l.reconcileOrders(context.Background()); err != nil {
		for _, db := range l.shards {
			_ = db.Close()
		}
		return nil, err
	}

	return l, nil
}

func (l *Ledger) optionsForShard(shard int, readOnly bool) *pebble.Options {
	var opts *pebble.Options
	if l.cfg.NewDBOptions != nil {
		opts = l.cfg.NewDBOptions(shard)
	}
	if opts == nil {
		opts = &pebble.Options{}
	}
	// The ledger owns the filesystem namespace for its root. User options may
	// tune Pebble but must not redirect these databases elsewhere.
	opts.FS = l.fs
	opts.ReadOnly = readOnly
	if opts.Logger == nil {
		if l.cfg.Logger != nil {
			opts.Logger = l.cfg.Logger
		} else {
			opts.Logger = ledgerLogger{}
		}
	}
	return opts
}

// Root returns the ledger root directory.
func (l *Ledger) Root() string { return l.root }

// ShardCount returns the number of shards.
func (l *Ledger) ShardCount() int { return len(l.shards) }

// Shard returns the underlying Pebble DB for a shard. It is intended for
// advanced auditing, compaction tests, and key-range scans. Callers must not
// bypass the ledger's transfer protocol for cross-shard transactions.
func (l *Ledger) Shard(shard ShardID) (*pebble.DB, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if int(shard) < 0 || int(shard) >= len(l.shards) {
		return nil, fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, shard)
	}
	return l.shards[shard], nil
}

func (l *Ledger) checkOpen() error {
	if l.closed.Load() {
		return ErrClosed
	}
	return nil
}

func checkAccountRef(ref AccountRef, shardCount int) error {
	if int(ref.Shard) < 0 || int(ref.Shard) >= shardCount {
		return fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, ref.Shard)
	}
	if ref.Account == "" {
		return fmt.Errorf("%w: account is empty", ErrInvalidRequest)
	}
	return nil
}

// Close closes all active shards. A FreezeView opened from this ledger owns
// its own read-only checkpoint databases and remains usable until that view
// is closed; this allows an audit reader to outlive the active ledger handle.
func (l *Ledger) Close() error {
	if !l.closed.CompareAndSwap(false, true) {
		return nil
	}
	var errs []error
	for _, db := range l.shards {
		if err := db.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close shard: %w", err))
		}
	}

	l.sessionMu.Lock()
	sessions := make([]*freezeSession, 0, len(l.sessions))
	for _, session := range l.sessions {
		sessions = append(sessions, session)
	}
	l.sessions = make(map[string]*freezeSession)
	l.sessionMu.Unlock()
	for _, session := range sessions {
		if err := session.close(); err != nil {
			errs = append(errs, fmt.Errorf("close freeze view: %w", err))
		}
	}
	return errors.Join(errs...)
}

// Balance returns the committed balance of an account. A missing account has
// balance zero.
func (l *Ledger) Balance(ctx context.Context, ref AccountRef) (int64, error) {
	if err := l.checkOpen(); err != nil {
		return 0, err
	}
	if err := checkAccountRef(ref, len(l.shards)); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	value, err := dbGet(l.shards[ref.Shard], accountKey(ref.Account))
	if isNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("ledger: read balance %d/%s: %w", ref.Shard, ref.Account, err)
	}
	balance, err := decodeBalance(value)
	if err != nil {
		return 0, err
	}
	return balance, nil
}

// CreateAccount creates an account with the supplied initial balance. It
// returns ErrAccountExists if the account already exists.
func (l *Ledger) CreateAccount(ctx context.Context, ref AccountRef, initial int64) error {
	if err := l.checkOpen(); err != nil {
		return err
	}
	if err := checkAccountRef(ref, len(l.shards)); err != nil {
		return err
	}
	if initial < 0 {
		return fmt.Errorf("%w: initial balance cannot be negative", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	unlock := l.accountLocks.Lock(accountLockKey(int(ref.Shard), ref.Account))
	defer unlock()

	db := l.shards[ref.Shard]
	if _, err := dbGet(db, accountKey(ref.Account)); err == nil {
		return ErrAccountExists
	} else if !isNotFound(err) {
		return fmt.Errorf("ledger: check account: %w", err)
	}
	if err := db.Set(accountKey(ref.Account), encodeBalance(initial), pebble.Sync); err != nil {
		return fmt.Errorf("ledger: create account: %w", err)
	}
	return nil
}

// Deposit adds amount to an account and returns the new balance.
func (l *Ledger) Deposit(ctx context.Context, ref AccountRef, amount int64) (int64, error) {
	if err := l.checkOpen(); err != nil {
		return 0, err
	}
	if err := checkAccountRef(ref, len(l.shards)); err != nil {
		return 0, err
	}
	if amount <= 0 {
		return 0, fmt.Errorf("%w: deposit amount must be positive", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	unlock := l.accountLocks.Lock(accountLockKey(int(ref.Shard), ref.Account))
	defer unlock()

	db := l.shards[ref.Shard]
	current, err := l.readBalanceLocked(db, ref.Account)
	if err != nil {
		return 0, err
	}
	next := current + amount
	if err := db.Set(accountKey(ref.Account), encodeBalance(next), pebble.Sync); err != nil {
		return 0, fmt.Errorf("ledger: deposit: %w", err)
	}
	return next, nil
}

// Withdraw removes amount from an account if sufficient funds are available.
func (l *Ledger) Withdraw(ctx context.Context, ref AccountRef, amount int64) (int64, error) {
	if err := l.checkOpen(); err != nil {
		return 0, err
	}
	if err := checkAccountRef(ref, len(l.shards)); err != nil {
		return 0, err
	}
	if amount <= 0 {
		return 0, fmt.Errorf("%w: withdrawal amount must be positive", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	unlock := l.accountLocks.Lock(accountLockKey(int(ref.Shard), ref.Account))
	defer unlock()

	db := l.shards[ref.Shard]
	current, err := l.readBalanceLocked(db, ref.Account)
	if err != nil {
		return 0, err
	}
	// Reserved amounts backing active orders are not spendable by ordinary
	// withdrawals.
	reserved, err := l.sumOrderReserved(db, ref.Account)
	if err != nil {
		return 0, err
	}
	available := current - reserved
	if available < amount {
		return current, fmt.Errorf("%w: account %d/%s available %d (balance %d, reserved %d) < %d",
			ErrInsufficientFunds, ref.Shard, ref.Account, available, current, reserved, amount)
	}
	next := current - amount
	if err := db.Set(accountKey(ref.Account), encodeBalance(next), pebble.Sync); err != nil {
		return 0, fmt.Errorf("ledger: withdraw: %w", err)
	}
	return next, nil
}

func (l *Ledger) readBalanceLocked(db *pebble.DB, account string) (int64, error) {
	value, err := dbGet(db, accountKey(account))
	if isNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("ledger: read balance: %w", err)
	}
	return decodeBalance(value)
}

// CompactShard runs a full compaction on one active shard. It is primarily
// useful for concurrency and durability tests; Pebble also compacts in the
// background automatically.
func (l *Ledger) CompactShard(ctx context.Context, shard ShardID) error {
	if err := l.checkOpen(); err != nil {
		return err
	}
	if int(shard) < 0 || int(shard) >= len(l.shards) {
		return fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, shard)
	}
	return l.shards[shard].Compact(ctx, nil, nil, true)
}
