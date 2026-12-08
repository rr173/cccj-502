package ledger

import (
	"context"
	"errors"
	"fmt"
	"sort"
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
	cfg          Config
	fs           vfs.FS
	root         string
	shardRoot    string
	freezeRoot   string
	topologyPath string
	migRoot      string

	shardCount int
	shardDirs  []string
	shards     []*pebble.DB

	// dirMu guards shardDirs (the durable topology's in-memory mirror) when a
	// migration publishes a new shard directory.
	dirMu sync.RWMutex

	// shardLocks provides per-shard read leases for the duration of a ledger
	// operation that uses the shard's Pebble DB and an exclusive write lease
	// around the online cutover that swaps the DB handle and closes the
	// retired one. Pebble forbids closing a DB concurrently with other use, so
	// the cutover must drain every leased operation first.
	shardLocks []sync.RWMutex

	accountLocks *keyedLocks

	// gate serializes the commit phases of cross-shard transfers with freeze
	// barrier creation and migration cutover. Ordinary account writes do not
	// take this gate; Pebble checkpoints also do not block normal Pebble writes.
	gate sync.RWMutex

	// freezeMu serializes name publication and deletion.
	freezeMu sync.Mutex

	sessionMu sync.Mutex
	sessions  map[string]*freezeSession
	// closing tracks sessions whose last handle is closing. A new opener for
	// the same name waits for the old Pebble directory locks to be released.
	closing map[string]chan struct{}

	// migMu guards activeMigs. At most one live migration run exists per
	// shard; repeated applications for the same shard and target attach to it
	// or resume its durable record after a restart.
	migMu      sync.Mutex
	activeMigs map[int]*migrationRun
	migWg      sync.WaitGroup

	// bgCtx is canceled by Close so background migration runs can stop at
	// their next cancellation check.
	bgCtx    context.Context
	bgCancel context.CancelFunc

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
//	  topology.json                 # durable shard-index -> current directory
//	  shards/shard-00/...           # default location of each active shard
//	  shards/shard-01/...
//	  migrations/mig-<token>.json   # durable online-shard-migration records
//	  freezes/freeze-<encoded-name>/freeze.json and shard-XX checkpoints
//
// When topology.json is absent every shard uses its historical
// shards/shard-XX directory. A successful online relocation (MigrateShard)
// atomically updates topology.json to the shard's new directory; the root
// remains the stable entry point across restarts and after the old shard
// directory is removed.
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
	topologyPath := fs.PathJoin(root, topologyManifestName)
	migRoot := fs.PathJoin(root, migrationRootName)
	if err := fs.MkdirAll(shardRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create shard root: %w", err)
	}
	if err := fs.MkdirAll(freezeRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create freeze root: %w", err)
	}
	if err := fs.MkdirAll(migRoot, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create migration root: %w", err)
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	l := &Ledger{
		cfg:          resolved,
		fs:           fs,
		root:         root,
		shardRoot:    shardRoot,
		freezeRoot:   freezeRoot,
		topologyPath: topologyPath,
		migRoot:      migRoot,
		shardCount:   shardCount,
		shardDirs:    make([]string, shardCount),
		shards:       make([]*pebble.DB, 0, shardCount),
		shardLocks:   make([]sync.RWMutex, shardCount),
		accountLocks: newKeyedLocks(),
		sessions:     make(map[string]*freezeSession),
		closing:      make(map[string]chan struct{}),
		activeMigs:   make(map[int]*migrationRun),
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
	}

	// The topology registry is the durable mapping from shard index to its
	// current directory. Ledgers created before this feature have no
	// topology file and default to the historical shards/shard-XX layout.
	topology, err := loadTopology(fs, topologyPath)
	if err != nil {
		bgCancel()
		return nil, err
	}
	for i := 0; i < shardCount; i++ {
		dir := fs.PathJoin(shardRoot, fmt.Sprintf("shard-%02d", i))
		if topology != nil {
			if entry := topology.entry(i); entry != nil && entry.Dir != "" {
				dir = normalizeShardDir(fs, root, entry.Dir)
			}
		}
		l.shardDirs[i] = dir
	}

	opened := make([]*pebble.DB, 0, shardCount)
	for i := 0; i < shardCount; i++ {
		dir := l.shardDirs[i]
		opts := l.optionsForShard(i, false)
		db, err := pebble.Open(dir, opts)
		if err != nil {
			for _, openedDB := range opened {
				_ = openedDB.Close()
			}
			bgCancel()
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
		bgCancel()
		return nil, err
	}
	if err := l.reconcileOrders(context.Background()); err != nil {
		for _, db := range l.shards {
			_ = db.Close()
		}
		bgCancel()
		return nil, err
	}
	if err := l.reconcileSweeps(context.Background()); err != nil {
		for _, db := range l.shards {
			_ = db.Close()
		}
		bgCancel()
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
//
// The returned handle is the shard's current database at call time. An
// online migration may later replace and close the retired handle; advanced
// callers that drive repeated maintenance should re-fetch the handle per
// operation (as CompactShard does).
func (l *Ledger) Shard(shard ShardID) (*pebble.DB, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	i := int(shard)
	if i < 0 || i >= len(l.shards) {
		return nil, fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, shard)
	}
	l.shardLocks[i].RLock()
	db := l.shards[i]
	l.shardLocks[i].RUnlock()
	return db, nil
}

// ShardDirectory returns the current effective on-disk directory of shard.
// The directory is the path recorded in the durable topology registry and is
// the directory that will be opened on the next Ledger.Open from the same
// root.
func (l *Ledger) ShardDirectory(shard ShardID) (string, error) {
	if err := l.checkOpen(); err != nil {
		return "", err
	}
	i := int(shard)
	if i < 0 || i >= len(l.shardDirs) {
		return "", fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, shard)
	}
	l.dirMu.RLock()
	dir := l.shardDirs[i]
	l.dirMu.RUnlock()
	return dir, nil
}

// ShardPath is an alias for ShardDirectory.
func (l *Ledger) ShardPath(shard ShardID) (string, error) {
	return l.ShardDirectory(shard)
}

// leaseShardsRead acquires read leases on the given shards for the duration
// of one ledger operation. The returned unlock function releases them in
// reverse acquisition order. Duplicate shards are acquired once and indices
// are sorted so callers never acquire leases in conflicting orders. A read
// lease prevents the migration cutover from swapping and closing that
// shard's DB while the operation is using it.
func (l *Ledger) leaseShardsRead(shards ...int) func() {
	unique := make([]int, 0, len(shards))
	seen := make(map[int]struct{}, len(shards))
	for _, shard := range shards {
		if shard < 0 || shard >= len(l.shardLocks) {
			continue
		}
		if _, ok := seen[shard]; ok {
			continue
		}
		seen[shard] = struct{}{}
		unique = append(unique, shard)
	}
	sort.Ints(unique)
	for _, shard := range unique {
		l.shardLocks[shard].RLock()
	}
	return func() {
		for i := len(unique) - 1; i >= 0; i-- {
			l.shardLocks[unique[i]].RUnlock()
		}
	}
}

// leaseAllShardsRead acquires read leases on every shard, for operations
// that locate records by scanning the whole topology.
func (l *Ledger) leaseAllShardsRead() func() {
	indices := make([]int, len(l.shardLocks))
	for i := range l.shardLocks {
		indices[i] = i
	}
	return l.leaseShardsRead(indices...)
}

// leaseShardWrite acquires the exclusive cutover lease for one shard. It
// drains every operation holding a read lease on the shard; the caller may
// then swap the DB handle and close the retired database safely.
func (l *Ledger) leaseShardWrite(shard int) func() {
	l.shardLocks[shard].Lock()
	return func() { l.shardLocks[shard].Unlock() }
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
	// Stop any background migration run before closing the shard databases.
	// A run that is blocked inside an uninterruptible filesystem write is
	// expected to be unblocked by the caller before Close.
	if l.bgCancel != nil {
		l.bgCancel()
	}
	l.migWg.Wait()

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

	unlockShard := l.leaseShardsRead(int(ref.Shard))
	defer unlockShard()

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

	unlockShard := l.leaseShardsRead(int(ref.Shard))
	defer unlockShard()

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

	unlockShard := l.leaseShardsRead(int(ref.Shard))
	defer unlockShard()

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

	unlockShard := l.leaseShardsRead(int(ref.Shard))
	defer unlockShard()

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
	unlock := l.leaseShardsRead(int(shard))
	defer unlock()
	return l.shards[shard].Compact(ctx, nil, nil, true)
}
