package ledger

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// FreezeView is a read-only, immutable named audit snapshot across all
// ledger shards. A view may be used concurrently by many readers; Pebble
// iterators and point reads are safe for concurrent use.
type FreezeView struct {
	name    string
	session *freezeSession
}

type freezeSession struct {
	ledger    *Ledger
	name      string
	dir       string
	manifest  freezeManifest
	dbs       []*pebble.DB
	refs      atomic.Int32
	closeOnce sync.Once
	closeErr  error
}

// Name returns the exact durable freeze name.
func (v *FreezeView) Name() string {
	if v == nil {
		return ""
	}
	return v.name
}

// ShardCount returns the number of shard checkpoints in the view.
func (v *FreezeView) ShardCount() int {
	if v == nil || v.session == nil {
		return 0
	}
	return len(v.session.dbs)
}

// CreatedAt returns when the freeze was published.
func (v *FreezeView) CreatedAt() time.Time {
	if v == nil || v.session == nil {
		return time.Time{}
	}
	return v.session.manifest.CreatedAt
}

// DB returns the read-only Pebble checkpoint for one shard. It is provided for
// advanced audit scans and Pebble-native iterators.
func (v *FreezeView) DB(shard ShardID) (*pebble.DB, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	if int(shard) < 0 || int(shard) >= len(v.session.dbs) {
		return nil, fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, shard)
	}
	return v.session.dbs[shard], nil
}

// Balance returns the account balance as captured by the freeze.
func (v *FreezeView) Balance(ref AccountRef) (int64, error) {
	if v == nil || v.session == nil {
		return 0, ErrClosed
	}
	if err := checkAccountRef(ref, len(v.session.dbs)); err != nil {
		return 0, err
	}
	value, err := dbGet(v.session.dbs[ref.Shard], accountKey(ref.Account))
	if isNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("ledger: read frozen balance %d/%s: %w", ref.Shard, ref.Account, err)
	}
	return decodeBalance(value)
}

// BalanceAt is a convenience wrapper around Balance.
func (v *FreezeView) BalanceAt(shard int, account string) (int64, error) {
	return v.Balance(AccountRef{Shard: ShardID(shard), Account: account})
}

// AccountBalances returns all account balances in one frozen shard.
func (v *FreezeView) AccountBalances(shard ShardID) (map[string]int64, error) {
	db, err := v.DB(shard)
	if err != nil {
		return nil, err
	}
	prefix := []byte(accountKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixEnd(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	balances := make(map[string]int64)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		account := string(key[len(prefix):])
		balance, err := decodeBalance(iter.Value())
		if err != nil {
			return nil, err
		}
		balances[account] = balance
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return balances, nil
}

// Transfer returns a complete cross-shard transfer visible in the freeze.
// Transfers that were not fully committed at the barrier are absent and return
// ErrTransferNotFound rather than a one-sided record.
func (v *FreezeView) Transfer(id string) (*TransferRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	if id == "" {
		return nil, fmt.Errorf("%w: transfer ID is empty", ErrInvalidRequest)
	}
	legs := make(map[int]*TransferLeg, len(v.session.dbs))
	for shard, db := range v.session.dbs {
		value, err := dbGet(db, transferKey(id))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read frozen transfer %s from shard %d: %w", id, shard, err)
		}
		leg, err := decodeJSON[TransferLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}
	record, ok := completeTransferGroup(id, legs)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not complete in freeze %q", ErrTransferNotFound, id, v.name)
	}
	return record, nil
}

// Transfers returns every complete cross-shard transfer visible in the freeze,
// sorted by transfer ID.
func (v *FreezeView) Transfers() ([]TransferRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	groups := make(map[string]map[int]*TransferLeg)
	for shard, db := range v.session.dbs {
		legs, err := scanShardTransferLegs(db)
		if err != nil {
			return nil, err
		}
		for id, leg := range legs {
			group, ok := groups[id]
			if !ok {
				group = make(map[int]*TransferLeg)
				groups[id] = group
			}
			group[shard] = leg
		}
	}

	records := make([]TransferRecord, 0, len(groups))
	for id, legs := range groups {
		record, ok := completeTransferGroup(id, legs)
		if !ok {
			// The barrier and recovery protocol make this impossible for a
			// published freeze. Skip incomplete groups defensively so audit
			// readers never report a one-sided transfer.
			continue
		}
		records = append(records, *record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records, nil
}

// Close releases this view handle. A shared session is closed only after all
// handles from the same Ledger have been closed.
func (v *FreezeView) Close() error {
	if v == nil || v.session == nil {
		return nil
	}
	session := v.session
	v.session = nil

	if session.ledger == nil {
		if session.refs.Add(-1) > 0 {
			return nil
		}
		return session.close()
	}

	l := session.ledger
	l.sessionMu.Lock()
	remaining := session.refs.Add(-1)
	if remaining > 0 {
		l.sessionMu.Unlock()
		return nil
	}
	if l.sessions[session.name] == session {
		delete(l.sessions, session.name)
	}
	done := make(chan struct{})
	l.closing[session.name] = done
	l.sessionMu.Unlock()

	err := session.close()
	close(done)

	l.sessionMu.Lock()
	if l.closing[session.name] == done {
		delete(l.closing, session.name)
	}
	l.sessionMu.Unlock()
	return err
}

func (s *freezeSession) close() error {
	s.closeOnce.Do(func() {
		for _, db := range s.dbs {
			if err := db.Close(); err != nil {
				s.closeErr = errors.Join(s.closeErr, err)
			}
		}
	})
	return s.closeErr
}

func (l *Ledger) freezePath(name string) string {
	return l.fs.PathJoin(l.freezeRoot, freezeDirectoryName(name))
}

// CreateFreeze creates and publishes a durable named audit freeze and returns
// an open read-only view. The freeze is taken at a cross-shard transfer
// barrier: all transfers active at the start of the barrier are reconciled to
// a terminal state before the per-shard checkpoints are captured.
func (l *Ledger) CreateFreeze(ctx context.Context, name string) (*FreezeView, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateFreezeName(name); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.freezeMu.Lock()
	defer l.freezeMu.Unlock()

	finalDir := l.freezePath(name)
	if pathExists(l.fs, finalDir) {
		return nil, fmt.Errorf("%w: %q", ErrFreezeExists, name)
	}

	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	tmpDir := l.fs.PathJoin(l.freezeRoot, ".tmp-"+token)
	if err := l.fs.MkdirAll(tmpDir, 0o755); err != nil {
		return nil, fmt.Errorf("ledger: create temporary freeze directory: %w", err)
	}
	publishSucceeded := false
	defer func() {
		if !publishSucceeded {
			_ = l.fs.RemoveAll(tmpDir)
		}
	}()

	manifest := freezeManifest{
		Version:    freezeManifestVersion,
		Name:       name,
		CreatedAt:  time.Now().UTC(),
		ShardCount: len(l.shards),
		Protocol:   "pebble-checkpoint-v1",
		Shards:     make([]freezeShardManifest, 0, len(l.shards)),
	}

	// The write barrier excludes every Transfer commit phase. Ordinary account
	// writes and Pebble background compaction continue independently; the
	// checkpoint API itself releases the DB mutex while copying files.
	if err := func() error {
		l.gate.Lock()
		defer l.gate.Unlock()

		// Hold read leases on every shard for the reconcile and checkpoint
		// loop. A migration cutover takes gate-write first and then the
		// shard write lease, so the two barriers are fully serialized and a
		// checkpoint never observes a half-swapped shard handle.
		unlockShards := l.leaseAllShardsRead()
		defer unlockShards()

		if err := l.reconcileTransfers(ctx); err != nil {
			return err
		}
		if err := l.reconcileOrders(ctx); err != nil {
			return err
		}
		if err := l.reconcileSweeps(ctx); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		for i, db := range l.shards {
			rel := fmt.Sprintf("shard-%02d", i)
			dest := l.fs.PathJoin(tmpDir, rel)
			if err := db.Checkpoint(dest, pebble.WithFlushedWAL()); err != nil {
				return fmt.Errorf("ledger: checkpoint shard %d: %w", i, err)
			}
			manifest.Shards = append(manifest.Shards, freezeShardManifest{
				Index: i,
				Path:  rel,
			})
		}
		return nil
	}(); err != nil {
		return nil, err
	}

	manifestPath := l.fs.PathJoin(tmpDir, freezeManifestName)
	if err := writeJSONFile(l.fs, manifestPath, manifest); err != nil {
		return nil, fmt.Errorf("ledger: write freeze manifest: %w", err)
	}
	if err := syncDirectory(l.fs, tmpDir); err != nil {
		return nil, fmt.Errorf("ledger: sync freeze directory: %w", err)
	}
	if err := l.fs.Rename(tmpDir, finalDir); err != nil {
		return nil, fmt.Errorf("ledger: publish freeze %q: %w", name, err)
	}
	publishSucceeded = true
	if err := syncDirectory(l.fs, l.freezeRoot); err != nil {
		// The rename is visible in the running filesystem and the manifest and
		// checkpoint directory were synced. A parent-directory sync failure is
		// still reported so callers do not treat publication as fully durable.
		return nil, fmt.Errorf("ledger: sync freeze registry after publishing %q: %w", name, err)
	}

	view, err := l.acquireFreezeSession(name, finalDir, &manifest)
	if err != nil {
		return nil, err
	}
	return view, nil
}

// OpenFreeze reopens a durable named freeze from disk. Multiple calls on the
// same Ledger share the underlying read-only Pebble databases and reference
// count their handles.
func (l *Ledger) OpenFreeze(name string) (*FreezeView, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateFreezeName(name); err != nil {
		return nil, err
	}
	dir := l.freezePath(name)
	manifest, err := readJSONFile[freezeManifest](l.fs, l.fs.PathJoin(dir, freezeManifestName))
	if err != nil {
		if pathExists(l.fs, dir) {
			return nil, fmt.Errorf("ledger: read freeze manifest %q: %w", name, err)
		}
		return nil, fmt.Errorf("%w: %q", ErrFreezeNotFound, name)
	}
	if manifest.Name != name {
		return nil, fmt.Errorf("ledger: freeze directory manifest name %q does not match requested %q",
			manifest.Name, name)
	}
	return l.acquireFreezeSession(name, dir, manifest)
}

// DeleteFreeze removes one named view. It never deletes active shard data or
// another freeze directory. Hard-linked checkpoint files keep the underlying
// inodes alive for the active database and other checkpoints until their own
// directory links are removed.
func (l *Ledger) DeleteFreeze(name string) error {
	if err := l.checkOpen(); err != nil {
		return err
	}
	if err := validateFreezeName(name); err != nil {
		return err
	}

	l.freezeMu.Lock()
	defer l.freezeMu.Unlock()

	dir := l.freezePath(name)
	if !pathExists(l.fs, dir) {
		return fmt.Errorf("%w: %q", ErrFreezeNotFound, name)
	}
	if err := l.fs.RemoveAll(dir); err != nil {
		return fmt.Errorf("ledger: delete freeze %q: %w", name, err)
	}
	if err := syncDirectory(l.fs, l.freezeRoot); err != nil {
		return fmt.Errorf("ledger: sync freeze registry after delete: %w", err)
	}

	// Remove the cached session from the name map. Existing handles remain
	// valid until closed because freezeSession owns its Pebble DB handles; if
	// the last handle is closing, acquireFreezeSession waits for its locks.
	l.sessionMu.Lock()
	delete(l.sessions, name)
	l.sessionMu.Unlock()
	return nil
}

// ListFreezes returns all durable freeze names known to this ledger.
func (l *Ledger) ListFreezes(ctx context.Context) ([]FreezeInfo, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := l.fs.List(l.freezeRoot)
	if err != nil {
		return nil, fmt.Errorf("ledger: list freezes: %w", err)
	}
	infos := make([]FreezeInfo, 0, len(entries))
	for _, entry := range entries {
		if len(entry) < len("freeze-") || entry[:len("freeze-")] != "freeze-" {
			continue
		}
		dir := l.fs.PathJoin(l.freezeRoot, entry)
		manifest, err := readJSONFile[freezeManifest](l.fs, l.fs.PathJoin(dir, freezeManifestName))
		if err != nil {
			return nil, fmt.Errorf("ledger: read freeze manifest in %q: %w", entry, err)
		}
		infos = append(infos, FreezeInfo{
			Name:       manifest.Name,
			CreatedAt:  manifest.CreatedAt,
			ShardCount: manifest.ShardCount,
			Path:       dir,
		})
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Name < infos[j].Name })
	return infos, nil
}

func (l *Ledger) acquireFreezeSession(name, dir string, manifest *freezeManifest) (*FreezeView, error) {
	for {
		l.sessionMu.Lock()
		if session, ok := l.sessions[name]; ok {
			session.refs.Add(1)
			l.sessionMu.Unlock()
			return &FreezeView{name: name, session: session}, nil
		}
		if done, ok := l.closing[name]; ok {
			l.sessionMu.Unlock()
			<-done
			continue
		}

		// Hold the session lock across the Pebble opens. Pebble takes an
		// exclusive directory lock, so concurrent OpenFreeze calls for the same
		// name wait for the first session rather than racing to open the
		// checkpoint.
		session, err := openFreezeSession(l.fs, dir, manifest, func(shard int) *pebble.Options {
			return l.optionsForShard(shard, true)
		})
		if err != nil {
			l.sessionMu.Unlock()
			return nil, err
		}
		session.ledger = l
		session.name = name
		l.sessions[name] = session
		l.sessionMu.Unlock()
		return &FreezeView{name: name, session: session}, nil
	}
}

func openFreezeSession(
	fs vfs.FS,
	dir string,
	manifest *freezeManifest,
	newOptions func(shard int) *pebble.Options,
) (*freezeSession, error) {
	if manifest == nil {
		return nil, fmt.Errorf("ledger: nil freeze manifest")
	}
	if newOptions == nil {
		newOptions = func(int) *pebble.Options {
			return &pebble.Options{FS: fs, Logger: ledgerLogger{}}
		}
	}
	session := &freezeSession{
		name:     manifest.Name,
		dir:      dir,
		manifest: *manifest,
	}
	session.refs.Store(1)

	for _, shardManifest := range manifest.Shards {
		shardPath := fs.PathJoin(dir, shardManifest.Path)
		opts := newOptions(shardManifest.Index)
		if opts == nil {
			opts = &pebble.Options{}
		}
		opts.FS = fs
		opts.ReadOnly = true
		if opts.Logger == nil {
			opts.Logger = ledgerLogger{}
		}
		db, err := pebble.Open(shardPath, opts)
		if err != nil {
			for _, opened := range session.dbs {
				_ = opened.Close()
			}
			return nil, fmt.Errorf("ledger: open freeze shard %d at %q: %w",
				shardManifest.Index, shardPath, err)
		}
		session.dbs = append(session.dbs, db)
	}
	return session, nil
}

// OpenFreeze opens a named freeze from a ledger root without opening the
// active ledger shards. It is useful for standalone audit processes. Multiple
// concurrent readers should share the returned FreezeView because Pebble
// directory locks permit one opener per checkpoint directory.
func OpenFreeze(root, name string, filesystems ...vfs.FS) (*FreezeView, error) {
	fs := vfs.Default
	if len(filesystems) > 0 && filesystems[0] != nil {
		fs = filesystems[0]
	}
	if err := validateFreezeName(name); err != nil {
		return nil, err
	}
	dir := fs.PathJoin(root, "freezes", freezeDirectoryName(name))
	manifest, err := readJSONFile[freezeManifest](fs, fs.PathJoin(dir, freezeManifestName))
	if err != nil {
		if pathExists(fs, dir) {
			return nil, fmt.Errorf("ledger: read freeze manifest %q: %w", name, err)
		}
		return nil, fmt.Errorf("%w: %q", ErrFreezeNotFound, name)
	}
	if manifest.Name != name {
		return nil, fmt.Errorf("ledger: freeze directory manifest name %q does not match requested %q",
			manifest.Name, name)
	}
	session, err := openFreezeSession(fs, dir, manifest, nil)
	if err != nil {
		return nil, err
	}
	return &FreezeView{name: name, session: session}, nil
}

func randomToken() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("ledger: generate freeze token: %w", err)
	}
	return hex.EncodeToString(raw[:]), nil
}

// Compatibility aliases for callers that prefer audit-specific terminology.

// AuditFreezeView is an alias for FreezeView.
type AuditFreezeView = FreezeView

// CreateAuditFreeze is an alias for CreateFreeze.
func (l *Ledger) CreateAuditFreeze(ctx context.Context, name string) (*FreezeView, error) {
	return l.CreateFreeze(ctx, name)
}

// OpenAuditFreeze is an alias for OpenFreeze.
func (l *Ledger) OpenAuditFreeze(name string) (*FreezeView, error) {
	return l.OpenFreeze(name)
}

// DeleteAuditFreeze is an alias for DeleteFreeze.
func (l *Ledger) DeleteAuditFreeze(name string) error {
	return l.DeleteFreeze(name)
}

// ListAuditFreezes is an alias for ListFreezes.
func (l *Ledger) ListAuditFreezes(ctx context.Context) ([]FreezeInfo, error) {
	return l.ListFreezes(ctx)
}
