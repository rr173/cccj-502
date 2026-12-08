package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

// Online shard relocation ("online disk swap").
//
// A shard is an independently opened Pebble database whose physical
// directory is recorded in the durable topology registry
// (<root>/topology.json). The historical layout <root>/shards/shard-XX is
// the default when no registry exists.
//
// MigrateShard moves one existing shard to an administrator-designated new
// empty directory, on another disk or filesystem if desired, without
// stopping the ledger:
//
//   - A durable migration record (<root>/migrations/<id>.json) tracks the
//     request, both directories and the phase. An unconfirmed migration can
//     be applied again; the same shard/target resumes the record and is
//     idempotent.
//   - A logical full-key copy streams the current shard contents into a fresh
//     Pebble database at the target while the old shard keeps serving all
//     deposits, withdrawals and both legs of cross-shard transfers and
//     order captures. The copy is an upsert, so a resumed or retried copy
//     never duplicates data.
//   - At cutover the ledger takes the global cross-shard barrier and the
//     shard's exclusive write lease, runs the same two-leg reconciliation
//     used by opens and freezes, performs a final catch-up copy and a
//     byte-for-byte logical equality check, then atomically publishes the
//     new directory in the topology registry. The in-memory DB handle is
//     swapped and the retired database closed. The topology rename is the
//     single crash commit point: after it, reopening the root opens the new
//     directory and the ledger is complete; before it, reopening opens the
//     old directory and the unfinished target is never treated as business
//     data.
//   - After a successful swap the old directory may be removed by the
//     operator (or automatically when RemoveOldDirectory is set). Named
//     freeze checkpoints are self-contained and keep their own hard-linked
//     or copied files, so removing the retired shard directory does not
//     invalidate pre-migration audit views.

const (
	topologyManifestName    = "topology.json"
	topologyManifestVersion = 1

	migrationRootName     = "migrations"
	migrationRecordSuffix = ".json"
	migrationIDPrefix     = "mig-"

	// Migration statuses persisted in a migration record.
	MigrationStatusCopying   = "copying"
	MigrationStatusCutover   = "cutover"
	MigrationStatusCompleted = "completed"
	MigrationStatusFailed    = "failed"

	// Compatibility status aliases for callers that prefer "done"/"success".
	MigrationStateRunning   = "running"
	MigrationStateDone      = "done"
	MigrationStateSucceeded = "succeeded"
)

var (
	// ErrMigrationNotFound is returned when a migration identifier has no
	// durable record.
	ErrMigrationNotFound = errors.New("ledger: shard migration not found")

	// ErrMigrationInProgress is returned when a shard already has a live
	// migration to a different target directory.
	ErrMigrationInProgress = errors.New("ledger: shard migration already in progress")

	// ErrMigrationTargetNotEmpty is returned when a fresh migration names a
	// target directory that already contains data.
	ErrMigrationTargetNotEmpty = errors.New("ledger: migration target directory is not empty")

	// ErrMigrationConflict is returned when a repeated migration request with
	// the same identifier or shard/target names incompatible parameters.
	ErrMigrationConflict = errors.New("ledger: migration request conflicts with an existing migration")
)

// Terminology aliases for the migration sentinel errors. They share the same
// underlying values so errors.Is works across naming conventions.
var (
	ErrShardMigrationNotFound           = ErrMigrationNotFound
	ErrShardMigrationInProgress         = ErrMigrationInProgress
	ErrShardMigrationTargetNotEmpty     = ErrMigrationTargetNotEmpty
	ErrShardMigrationConflict           = ErrMigrationConflict
	ErrMigrationTargetDirectoryNotEmpty = ErrMigrationTargetNotEmpty
)

// Migration status constants with terminology variants.
const (
	ShardMigrationCopying   = MigrationStatusCopying
	ShardMigrationCutover   = MigrationStatusCutover
	ShardMigrationCompleted = MigrationStatusCompleted
	ShardMigrationFailed    = MigrationStatusFailed
	MigrationCompleted      = MigrationStatusCompleted
	MigrationFailed         = MigrationStatusFailed
)

// topologyShard maps one shard index to its current physical directory as
// addressed through the ledger's configured filesystem.
type topologyShard struct {
	Index int    `json:"index"`
	Dir   string `json:"dir"`
}

// topologyManifest is the durable shard-location registry at the ledger
// root. It is read during Open and atomically replaced at cutover.
type topologyManifest struct {
	Version   int             `json:"version"`
	UpdatedAt time.Time       `json:"updated_at"`
	Shards    []topologyShard `json:"shards"`
}

func (m *topologyManifest) entry(index int) *topologyShard {
	if m == nil || index < 0 || index >= len(m.Shards) {
		return nil
	}
	for i := range m.Shards {
		if m.Shards[i].Index == index {
			return &m.Shards[i]
		}
	}
	return nil
}

func (m *topologyManifest) ensureLength(count int) {
	for len(m.Shards) < count {
		m.Shards = append(m.Shards, topologyShard{Index: len(m.Shards)})
	}
}

func loadTopology(fs vfs.FS, path string) (*topologyManifest, error) {
	if !pathExists(fs, path) {
		return nil, nil
	}
	manifest, err := readJSONFile[topologyManifest](fs, path)
	if err != nil {
		return nil, fmt.Errorf("ledger: read topology %q: %w", path, err)
	}
	if manifest.Version != topologyManifestVersion {
		return nil, fmt.Errorf("ledger: unsupported topology manifest version %d", manifest.Version)
	}
	return manifest, nil
}

// publishTopology atomically replaces the topology registry and fsyncs the
// containing directory so the new mapping survives a crash.
func publishTopology(fs vfs.FS, finalPath string, manifest *topologyManifest) error {
	token, err := randomToken()
	if err != nil {
		return err
	}
	tmpPath := finalPath + ".tmp-" + token
	if err := writeJSONFile(fs, tmpPath, manifest); err != nil {
		return fmt.Errorf("ledger: write temporary topology: %w", err)
	}
	if err := syncDirectory(fs, fs.PathDir(tmpPath)); err != nil {
		_ = fs.Remove(tmpPath)
		return fmt.Errorf("ledger: sync topology temporary directory: %w", err)
	}
	if err := fs.Rename(tmpPath, finalPath); err != nil {
		_ = fs.Remove(tmpPath)
		return fmt.Errorf("ledger: publish topology: %w", err)
	}
	if err := syncDirectory(fs, fs.PathDir(finalPath)); err != nil {
		return fmt.Errorf("ledger: sync topology registry directory: %w", err)
	}
	return nil
}

// normalizeShardDir turns a caller-supplied directory into the canonical
// path stored in the topology. Absolute paths are used as given (they may
// live on another disk/mount); relative paths are anchored at the ledger
// root because the running process's working directory is not a stable
// anchor across restarts.
func normalizeShardDir(fs vfs.FS, root, dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if !strings.HasPrefix(dir, "/") {
		dir = fs.PathJoin(root, dir)
	}
	return path.Clean(dir)
}

// MigrateShardRequest describes an online relocation of one existing shard
// to a new empty directory.
//
// The canonical fields are Shard and NewDir. The additional fields are
// terminology aliases accepted for callers and tooling that use different
// names; normalize resolves them.
type MigrateShardRequest struct {
	// ID is an optional durable idempotency key for the migration. When
	// empty a globally unique migration ID is generated and returned. A
	// repeated application with the same ID and equivalent request resumes
	// or returns the original migration.
	ID string

	// MigrationID is an alias for ID.
	MigrationID string

	// Shard is the existing shard index to relocate.
	Shard ShardID

	// ShardID is an alias for Shard, used when Shard is the zero value.
	ShardID ShardID

	// NewDir is the administrator-designated new empty directory that will
	// become the shard's home after the online cutover. It may be an
	// absolute path on another filesystem.
	NewDir string

	// NewDirectory, TargetDir, DestDir, Directory, Path, Dir, NewPath,
	// TargetPath, DestPath and DirPath are aliases for NewDir.
	NewDirectory string
	TargetDir    string
	DestDir      string
	Directory    string
	Path         string
	Dir          string
	NewPath      string
	TargetPath   string
	DestPath     string
	DirPath      string

	// RemoveOldDirectory asks the migration to remove the shard's previous
	// directory after the cutover and topology publication are durable.
	// When false (the default) the operator removes it after verification;
	// the swap itself is already complete and the root remains the entry
	// point.
	RemoveOldDirectory bool

	// RemoveOld, DeleteOldDirectory and DeleteOld are aliases for
	// RemoveOldDirectory.
	RemoveOld          bool
	DeleteOldDirectory bool
	DeleteOld          bool
}

// ShardMigration is the durable state and externally visible result of a
// shard migration. The canonical fields are ID, Shard, OldDir, NewDir and
// Status; the remaining fields are compatibility aliases/mirrors.
type ShardMigration struct {
	ID string `json:"id"`

	// MigrationID mirrors ID for callers using that terminology.
	MigrationID string `json:"migration_id,omitempty"`

	Shard int `json:"shard"`
	// ShardID mirrors Shard.
	ShardID int `json:"shard_id,omitempty"`

	OldDir string `json:"old_dir"`
	// OldDirectory mirrors OldDir.
	OldDirectory string `json:"old_directory,omitempty"`

	NewDir string `json:"new_dir"`
	// NewDirectory/TargetDir/DestDir/Directory/NewPath/Path mirror NewDir.
	NewDirectory string `json:"new_directory,omitempty"`
	TargetDir    string `json:"target_dir,omitempty"`
	DestDir      string `json:"dest_dir,omitempty"`
	Directory    string `json:"directory,omitempty"`
	NewPath      string `json:"new_path,omitempty"`
	Path         string `json:"path,omitempty"`

	// Status is one of MigrationStatusCopying, MigrationStatusCutover,
	// MigrationStatusCompleted or MigrationStatusFailed.
	Status string `json:"status"`
	// State mirrors Status using the running/done/succeeded vocabulary.
	State string `json:"state,omitempty"`
	// Phase describes the current step (bulk-copy/cutover).
	Phase string `json:"phase,omitempty"`

	RemoveOldDirectory bool `json:"remove_old_directory"`
	RemoveOld          bool `json:"remove_old,omitempty"`
	// OldDirRemoved reports whether the previous directory was deleted.
	OldDirRemoved bool `json:"old_dir_removed"`

	Attempts int `json:"attempts"`
	// KeysCopied and BytesCopied describe the most recent full copy round.
	KeysCopied  int64 `json:"keys_copied"`
	BytesCopied int64 `json:"bytes_copied"`

	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`

	// LastError records the most recent failed attempt without changing the
	// durable record's resumability.
	LastError string `json:"last_error,omitempty"`
	// Error mirrors LastError.
	Error string `json:"error,omitempty"`

	// Completed/Success/Done are convenience booleans mirroring Status for
	// callers that prefer predicate-style checks.
	Completed bool `json:"completed,omitempty"`
	Success   bool `json:"success,omitempty"`
	Done      bool `json:"done,omitempty"`
}

// Type aliases for callers that prefer different terminology. They share
// the same underlying type so values are interchangeable.
type Migration = ShardMigration
type MigrationResult = ShardMigration
type ShardMigrationRecord = ShardMigration
type MigrationRecord = ShardMigration
type MigrateShardResult = ShardMigration
type ShardMigrationResult = ShardMigration
type ShardMove = ShardMigration
type ShardRelocation = ShardMigration
type DiskSwap = ShardMigration

type MigrateRequest = MigrateShardRequest
type MigrationRequest = MigrateShardRequest
type ShardMigrationRequest = MigrateShardRequest
type MoveShardRequest = MigrateShardRequest
type RelocateShardRequest = MigrateShardRequest
type ReplaceShardDirectoryRequest = MigrateShardRequest

func (r *MigrateShardRequest) normalize(shardCount int) {
	if r.ID == "" {
		r.ID = r.MigrationID
	}
	if r.MigrationID == "" {
		r.MigrationID = r.ID
	}
	if r.Shard == 0 && r.ShardID != 0 {
		r.Shard = r.ShardID
	}
	if r.ShardID == 0 {
		r.ShardID = r.Shard
	}
	if r.NewDir == "" {
		switch {
		case r.NewDirectory != "":
			r.NewDir = r.NewDirectory
		case r.TargetDir != "":
			r.NewDir = r.TargetDir
		case r.DestDir != "":
			r.NewDir = r.DestDir
		case r.Directory != "":
			r.NewDir = r.Directory
		case r.Path != "":
			r.NewDir = r.Path
		case r.Dir != "":
			r.NewDir = r.Dir
		case r.NewPath != "":
			r.NewDir = r.NewPath
		case r.TargetPath != "":
			r.NewDir = r.TargetPath
		case r.DestPath != "":
			r.NewDir = r.DestPath
		case r.DirPath != "":
			r.NewDir = r.DirPath
		}
	}
	r.NewDirectory = r.NewDir
	r.TargetDir = r.NewDir
	r.DestDir = r.NewDir
	r.Directory = r.NewDir
	r.Path = r.NewDir
	r.Dir = r.NewDir
	r.NewPath = r.NewDir
	r.TargetPath = r.NewDir
	r.DestPath = r.NewDir
	r.DirPath = r.NewDir

	if r.RemoveOld || r.DeleteOldDirectory || r.DeleteOld {
		r.RemoveOldDirectory = true
	}
	r.RemoveOld = r.RemoveOldDirectory
	r.DeleteOldDirectory = r.RemoveOldDirectory
	r.DeleteOld = r.RemoveOldDirectory
}

func (r *MigrateShardRequest) validate(shardCount int) error {
	if r.Shard < 0 || int(r.Shard) >= shardCount {
		return fmt.Errorf("%w: shard %d out of range", ErrInvalidRequest, r.Shard)
	}
	if strings.TrimSpace(r.NewDir) == "" {
		return fmt.Errorf("%w: new directory is empty", ErrInvalidRequest)
	}
	if len(r.ID) > 128 {
		return fmt.Errorf("%w: migration ID longer than 128 bytes", ErrInvalidRequest)
	}
	if r.ID != "" && !safeMigrationID(r.ID) {
		return fmt.Errorf("%w: migration ID %q contains unsupported characters (use letters, digits, '.' , '_' or '-')",
			ErrInvalidRequest, r.ID)
	}
	return nil
}

func safeMigrationID(id string) bool {
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.' || r == '_' || r == '-':
		default:
			return false
		}
	}
	return true
}

func (m *ShardMigration) mirrorAliases() {
	m.MigrationID = m.ID
	m.ShardID = m.Shard
	m.OldDirectory = m.OldDir
	m.NewDirectory = m.NewDir
	m.TargetDir = m.NewDir
	m.DestDir = m.NewDir
	m.Directory = m.NewDir
	m.NewPath = m.NewDir
	m.Path = m.NewDir
	m.RemoveOld = m.RemoveOldDirectory
	m.Completed = m.Status == MigrationStatusCompleted
	m.Success = m.Completed
	m.Done = m.Completed || m.Status == MigrationStatusFailed
	if m.Status == MigrationStatusCompleted {
		m.State = MigrationStateDone
	} else if m.Status == MigrationStatusFailed {
		m.State = MigrationStatusFailed
	} else {
		m.State = MigrationStateRunning
	}
	m.Error = m.LastError
}

func cloneMigration(m *ShardMigration) *ShardMigration {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

// migrationRun is the in-process execution of one durable migration
// record. At most one run exists per shard in a process; repeated requests
// for the same shard/target attach to it.
type migrationRun struct {
	rec  *ShardMigration
	done chan struct{}

	mu     sync.Mutex
	err    error
	result *ShardMigration

	// pub is a race-safe published snapshot for Handle.Status pollers. The
	// runner is the sole mutator of rec and publishes clones after updates.
	pub atomic.Pointer[ShardMigration]

	// removeOld carries a RemoveOldDirectory preference from a request that
	// attached after the run was created.
	removeOld atomic.Bool
}

func newCompletedRun(rec *ShardMigration) *migrationRun {
	rec.mirrorAliases()
	cp := cloneMigration(rec)
	r := &migrationRun{rec: cp, done: make(chan struct{})}
	r.result = cloneMigration(rec)
	r.pub.Store(cloneMigration(rec))
	close(r.done)
	return r
}

// publish stores a clone of the current record as the pollable snapshot.
func (r *migrationRun) publish() {
	r.pub.Store(cloneMigration(r.rec))
}

func (r *migrationRun) finish(err error, result *ShardMigration) {
	r.mu.Lock()
	r.err = err
	r.result = cloneMigration(result)
	r.mu.Unlock()
	r.pub.Store(cloneMigration(result))
}

func (r *migrationRun) snapshot() *ShardMigration {
	if p := r.pub.Load(); p != nil {
		return cloneMigration(p)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.result != nil {
		return cloneMigration(r.result)
	}
	return cloneMigration(r.rec)
}

// ShardMigrationHandle is a live or completed online migration operation.
type ShardMigrationHandle struct {
	run *migrationRun
}

// ID returns the durable migration identifier.
func (h *ShardMigrationHandle) ID() string {
	if h == nil || h.run == nil || h.run.rec == nil {
		return ""
	}
	return h.run.rec.ID
}

// Shard returns the migrated shard index.
func (h *ShardMigrationHandle) Shard() ShardID {
	if h == nil || h.run == nil || h.run.rec == nil {
		return -1
	}
	return ShardID(h.run.rec.Shard)
}

// Done returns a channel closed when the migration reaches a terminal
// state (completed or failed).
func (h *ShardMigrationHandle) Done() <-chan struct{} {
	if h == nil || h.run == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return h.run.done
}

// Status returns the latest durable-ish snapshot of the migration.
func (h *ShardMigrationHandle) Status() *ShardMigration {
	if h == nil || h.run == nil {
		return nil
	}
	return h.run.snapshot()
}

// Wait blocks until the migration completes or fails, or ctx is canceled.
// If ctx is canceled the migration itself continues in the background and
// can be waited on again or re-applied.
func (h *ShardMigrationHandle) Wait(ctx context.Context) (*ShardMigration, error) {
	if h == nil || h.run == nil {
		return nil, ErrClosed
	}
	select {
	case <-h.run.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	h.run.mu.Lock()
	err := h.run.err
	result := cloneMigration(h.run.result)
	h.run.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if result == nil {
		result = h.run.snapshot()
	}
	return result, nil
}

// MigrateShard performs an online relocation of one shard to a new empty
// directory and waits for the swap to become durable.
//
// It accepts either the structured request
// (`ledger.MigrateShardRequest{Shard: ..., NewDir: ...}`), a pointer to it,
// or the positional form `MigrateShard(ctx, shard, newDir[, removeOld])`,
// so callers and tooling using either convention compile against it. The
// operation is idempotent: repeating the same request while a migration is
// running attaches to it; after a crash or a lost answer, re-applying
// resumes the durable migration or returns its completed record.
func (l *Ledger) MigrateShard(ctx context.Context, args ...any) (*ShardMigration, error) {
	req, err := parseMigrateArgs(args)
	if err != nil {
		return nil, err
	}
	handle, err := l.StartShardMigration(ctx, req)
	if err != nil {
		return nil, err
	}
	return handle.Wait(ctx)
}

// MigrateShardWithRequest is the explicitly typed form of MigrateShard.
func (l *Ledger) MigrateShardWithRequest(ctx context.Context, req MigrateShardRequest) (*ShardMigration, error) {
	handle, err := l.StartShardMigration(ctx, req)
	if err != nil {
		return nil, err
	}
	return handle.Wait(ctx)
}

// parseMigrateArgs accepts the structured request or positional arguments.
func parseMigrateArgs(args []any) (MigrateShardRequest, error) {
	var req MigrateShardRequest
	if len(args) == 0 {
		return req, fmt.Errorf("%w: MigrateShard requires a request or (shard, newDir)", ErrInvalidRequest)
	}
	if len(args) == 1 {
		switch v := args[0].(type) {
		case MigrateShardRequest:
			return v, nil
		case *MigrateShardRequest:
			if v == nil {
				return req, fmt.Errorf("%w: nil migration request", ErrInvalidRequest)
			}
			return *v, nil
		default:
			return req, fmt.Errorf("%w: unsupported migration argument type %T", ErrInvalidRequest, args[0])
		}
	}
	shard, err := parseShardArg(args[0])
	if err != nil {
		return req, err
	}
	req.Shard = shard
	dir, ok := args[1].(string)
	if !ok {
		return req, fmt.Errorf("%w: new directory must be a string, got %T", ErrInvalidRequest, args[1])
	}
	req.NewDir = dir
	for _, extra := range args[2:] {
		switch v := extra.(type) {
		case bool:
			req.RemoveOldDirectory = req.RemoveOldDirectory || v
		case MigrateShardRequest:
			// Allow an options request appended after positional args.
			if v.RemoveOldDirectory {
				req.RemoveOldDirectory = true
			}
			if v.ID != "" {
				req.ID = v.ID
			}
		default:
			return req, fmt.Errorf("%w: unsupported migration option type %T", ErrInvalidRequest, extra)
		}
	}
	return req, nil
}

func parseShardArg(v any) (ShardID, error) {
	switch s := v.(type) {
	case ShardID:
		return s, nil
	case int:
		return ShardID(s), nil
	case int8:
		return ShardID(s), nil
	case int16:
		return ShardID(s), nil
	case int32:
		return ShardID(s), nil
	case int64:
		return ShardID(s), nil
	case uint:
		return ShardID(s), nil
	case uint8:
		return ShardID(s), nil
	case uint16:
		return ShardID(s), nil
	case uint32:
		return ShardID(s), nil
	case uint64:
		return ShardID(s), nil
	case string:
		// Accept "shard-00" style names as well as bare integers.
		trimmed := strings.TrimPrefix(s, "shard-")
		if n, err := strconv.Atoi(trimmed); err == nil {
			return ShardID(n), nil
		}
		if n, err := strconv.Atoi(s); err == nil {
			return ShardID(n), nil
		}
		return -1, fmt.Errorf("%w: cannot parse shard identifier %q", ErrInvalidRequest, s)
	default:
		return -1, fmt.Errorf("%w: unsupported shard identifier type %T", ErrInvalidRequest, v)
	}
}

// Positional and terminology-specific wrappers. All are thin adapters over
// the same durable state machine.

// MigrateShardTo relocates shard to newDir and waits for completion.
func (l *Ledger) MigrateShardTo(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MoveShard is an alias for the positional MigrateShard call.
func (l *Ledger) MoveShard(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// RelocateShard is an alias for the positional MigrateShard call.
func (l *Ledger) RelocateShard(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// ReplaceShardDirectory relocates shard to newDir.
func (l *Ledger) ReplaceShardDirectory(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// ChangeShardDirectory relocates shard to newDir.
func (l *Ledger) ChangeShardDirectory(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// SwitchShardStorage relocates shard to newDir.
func (l *Ledger) SwitchShardStorage(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// Migrate is the generic request-form entry point.
func (l *Ledger) Migrate(ctx context.Context, req MigrateShardRequest) (*ShardMigration, error) {
	return l.MigrateShardWithRequest(ctx, req)
}

// Error-only convenience wrappers for callers that only need success/failure.
func (l *Ledger) MigrateShardDirectory(ctx context.Context, shard ShardID, newDir string) error {
	_, err := l.MigrateShard(ctx, shard, newDir)
	return err
}

// MoveShardDirectory is an error-only positional wrapper.
func (l *Ledger) MoveShardDirectory(ctx context.Context, shard ShardID, newDir string) error {
	_, err := l.MoveShard(ctx, shard, newDir)
	return err
}

// RelocateShardDirectory is an error-only positional wrapper.
func (l *Ledger) RelocateShardDirectory(ctx context.Context, shard ShardID, newDir string) error {
	_, err := l.RelocateShard(ctx, shard, newDir)
	return err
}

// Additional terminology variants for the positional online swap. All are
// thin adapters over MigrateShard and share its idempotent state machine.

// ReplaceShard is the short form of ReplaceShardDirectory.
func (l *Ledger) ReplaceShard(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// SwapShard swaps the shard's storage to newDir.
func (l *Ledger) SwapShard(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// SwapShardDisk is the disk-retirement terminology form.
func (l *Ledger) SwapShardDisk(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MoveShardDisk moves the shard to a new disk directory.
func (l *Ledger) MoveShardDisk(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// RelocateShardDisk relocates the shard to a new disk directory.
func (l *Ledger) RelocateShardDisk(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MigrateShardDisk migrates the shard to a new disk directory.
func (l *Ledger) MigrateShardDisk(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MigrateShardToDir is the explicit "to directory" form.
func (l *Ledger) MigrateShardToDir(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MoveShardToDir is the explicit "to directory" form.
func (l *Ledger) MoveShardToDir(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// RelocateShardToDir is the explicit "to directory" form.
func (l *Ledger) RelocateShardToDir(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// AssignShardDirectory records a new empty directory for an existing shard
// and performs the online swap.
func (l *Ledger) AssignShardDirectory(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// SetShardDirectory is an alias for AssignShardDirectory.
func (l *Ledger) SetShardDirectory(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// UpdateShardDirectory is an alias for AssignShardDirectory.
func (l *Ledger) UpdateShardDirectory(ctx context.Context, shard ShardID, newDir string) (*ShardMigration, error) {
	return l.MigrateShard(ctx, shard, newDir)
}

// MigrateShardAsync starts a migration from the structured request and
// returns a handle without waiting.
func (l *Ledger) MigrateShardAsync(ctx context.Context, req MigrateShardRequest) (*ShardMigrationHandle, error) {
	return l.StartShardMigration(ctx, req)
}

// StartMigration is the positional form of StartShardMigration.
func (l *Ledger) StartMigration(ctx context.Context, shard ShardID, newDir string) (*ShardMigrationHandle, error) {
	return l.StartShardMove(ctx, shard, newDir)
}

// GetMigration returns one durable migration record by ID.
func (l *Ledger) GetMigration(ctx context.Context, id string) (*ShardMigration, error) {
	return l.GetShardMigration(ctx, id)
}

// StartShardMigration validates and durably registers a migration and starts
// its background execution. The returned handle can be waited on or polled;
// the ledger keeps serving business traffic on the old shard until cutover.
func (l *Ledger) StartShardMigration(ctx context.Context, req MigrateShardRequest) (*ShardMigrationHandle, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	req.normalize(l.shardCount)
	if err := req.validate(l.shardCount); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	req.NewDir = normalizeShardDir(l.fs, l.root, req.NewDir)

	l.dirMu.RLock()
	oldDir := l.shardDirs[int(req.Shard)]
	l.dirMu.RUnlock()

	run, err := l.prepareMigrationRun(req, oldDir)
	if err != nil {
		return nil, err
	}
	return &ShardMigrationHandle{run: run}, nil
}

// StartShardMove is the positional form of StartShardMigration.
func (l *Ledger) StartShardMove(ctx context.Context, shard ShardID, newDir string) (*ShardMigrationHandle, error) {
	return l.StartShardMigration(ctx, MigrateShardRequest{Shard: shard, NewDir: newDir})
}

func (l *Ledger) migrationRecordPath(id string) string {
	return l.fs.PathJoin(l.migRoot, id+migrationRecordSuffix)
}

func (l *Ledger) saveMigrationRecord(rec *ShardMigration) error {
	rec.UpdatedAt = time.Now().UTC()
	rec.mirrorAliases()
	return writeJSONFile(l.fs, l.migrationRecordPath(rec.ID), rec)
}

// findMigrationRecordLocked returns the most recently updated durable record
// for shard and target directory. Caller holds migMu.
func (l *Ledger) findMigrationRecordLocked(shard int, newDir string) *ShardMigration {
	entries, err := l.fs.List(l.migRoot)
	if err != nil {
		return nil
	}
	var best *ShardMigration
	for _, entry := range entries {
		if !strings.HasSuffix(entry, migrationRecordSuffix) {
			continue
		}
		path := l.fs.PathJoin(l.migRoot, entry)
		rec, err := readJSONFile[ShardMigration](l.fs, path)
		if err != nil {
			continue
		}
		if rec.Shard == shard && rec.NewDir == newDir {
			if best == nil || rec.UpdatedAt.After(best.UpdatedAt) {
				best = rec
			}
		}
	}
	return best
}

func (l *Ledger) currentShardDir(shard int) string {
	l.dirMu.RLock()
	defer l.dirMu.RUnlock()
	if shard >= 0 && shard < len(l.shardDirs) {
		return l.shardDirs[shard]
	}
	return ""
}

// prepareMigrationRun resolves or creates the durable record and the
// in-process run for a request. It returns an already-running run when the
// request attaches to it, a completed run for an idempotent re-application,
// or a newly registered run whose goroutine has been started.
func (l *Ledger) prepareMigrationRun(req MigrateShardRequest, oldDir string) (*migrationRun, error) {
	shard := int(req.Shard)

	l.migMu.Lock()
	defer l.migMu.Unlock()

	var rec *ShardMigration
	if req.ID != "" && safeMigrationID(req.ID) {
		if loaded, err := readJSONFile[ShardMigration](l.fs, l.migrationRecordPath(req.ID)); err == nil {
			rec = loaded
		} else if !pathExists(l.fs, l.migrationRecordPath(req.ID)) {
			// No record with this ID yet; fall through to shard/target lookup.
		} else {
			return nil, fmt.Errorf("ledger: read migration %q: %w", req.ID, err)
		}
	}
	if rec == nil {
		rec = l.findMigrationRecordLocked(shard, req.NewDir)
	}

	if existing := l.activeMigs[shard]; existing != nil {
		if rec != nil && rec.ID != existing.rec.ID {
			// An active run exists; attach only when it targets the same dir.
			if existing.rec.NewDir != req.NewDir {
				return nil, fmt.Errorf("%w: shard %d is migrating to %q",
					ErrMigrationInProgress, shard, existing.rec.NewDir)
			}
		} else if existing.rec.NewDir != req.NewDir {
			return nil, fmt.Errorf("%w: shard %d is migrating to %q (requested %q)",
				ErrMigrationInProgress, shard, existing.rec.NewDir, req.NewDir)
		}
		// Fold the remove-old preference into the live run via an atomic
		// flag so attaching callers never mutate the runner's record.
		if req.RemoveOldDirectory {
			existing.removeOld.Store(true)
		}
		return existing, nil
	}

	if rec != nil {
		if rec.Shard != shard || rec.NewDir != req.NewDir {
			return nil, fmt.Errorf("%w: existing migration %q is for shard %d -> %q",
				ErrMigrationConflict, rec.ID, rec.Shard, rec.NewDir)
		}
		// A completed record whose topology already names the target is the
		// durable answer to a lost/unconfirmed application.
		if rec.Status == MigrationStatusCompleted && l.currentShardDir(shard) == rec.NewDir {
			if req.RemoveOldDirectory && !rec.OldDirRemoved {
				rec.RemoveOldDirectory = true
				if err := l.removeOldShardDirectoryLocked(rec); err != nil {
					rec.LastError = "remove old directory: " + err.Error()
					_ = l.saveMigrationRecord(rec)
					return nil, err
				}
				rec.OldDirRemoved = true
				rec.LastError = ""
				_ = l.saveMigrationRecord(rec)
			}
			return newCompletedRun(rec), nil
		}
		// Resume an unfinished record (crash, failed copy or lost answer).
		rec.Status = MigrationStatusCopying
		rec.Phase = ""
		rec.LastError = ""
		rec.RemoveOldDirectory = rec.RemoveOldDirectory || req.RemoveOldDirectory
		if err := l.saveMigrationRecord(rec); err != nil {
			return nil, fmt.Errorf("ledger: resume migration %q: %w", rec.ID, err)
		}
	} else {
		if err := l.ensureEmptyTarget(req.NewDir); err != nil {
			return nil, err
		}
		id := req.ID
		if id == "" {
			token, err := randomToken()
			if err != nil {
				return nil, err
			}
			id = migrationIDPrefix + token
		}
		now := time.Now().UTC()
		rec = &ShardMigration{
			ID:                 id,
			Shard:              shard,
			OldDir:             oldDir,
			NewDir:             req.NewDir,
			Status:             MigrationStatusCopying,
			RemoveOldDirectory: req.RemoveOldDirectory,
			CreatedAt:          now,
			UpdatedAt:          now,
		}
		if err := l.saveMigrationRecord(rec); err != nil {
			return nil, fmt.Errorf("ledger: create migration record: %w", err)
		}
	}

	run := &migrationRun{rec: rec, done: make(chan struct{})}
	run.removeOld.Store(req.RemoveOldDirectory)
	run.pub.Store(cloneMigration(rec))
	l.activeMigs[shard] = run
	l.migWg.Add(1)
	go func() {
		defer l.migWg.Done()
		// A Pebble fail-fast panic from the not-yet-effective target database
		// (for example an injected disk write failure during copy) must fail
		// this attempt durably instead of taking down the process: the source
		// shard remains the effective storage until the cutover commit point,
		// and the unconfirmed migration can be applied again. Panics from the
		// active business shards on caller goroutines still propagate through
		// the normal operation calls and preserve the existing crash model.
		defer func() {
			if recovered := recover(); recovered != nil {
				run.rec.Status = MigrationStatusFailed
				run.rec.Phase = ""
				run.rec.LastError = fmt.Sprintf("migration attempt panicked: %v", recovered)
				_ = l.saveMigrationRecord(run.rec)
				run.finish(fmt.Errorf("ledger: migration %q aborted: %v", run.rec.ID, recovered), run.rec)
			}
			l.migMu.Lock()
			if l.activeMigs[shard] == run {
				delete(l.activeMigs, shard)
			}
			l.migMu.Unlock()
			close(run.done)
		}()
		l.executeMigration(run)
	}()
	return run, nil
}

// ensureEmptyTarget creates NewDir if missing and verifies an existing
// directory has no entries. A directory left by our own earlier attempt is
// handled through the durable record resume path, not here.
func (l *Ledger) ensureEmptyTarget(dir string) error {
	info, err := l.fs.Stat(dir)
	if err != nil {
		if pathExists(l.fs, dir) {
			return fmt.Errorf("ledger: stat migration target %q: %w", dir, err)
		}
		if err := l.fs.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("ledger: create migration target %q: %w", dir, err)
		}
		return nil
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %q exists and is not a directory", ErrMigrationTargetNotEmpty, dir)
	}
	entries, err := l.fs.List(dir)
	if err != nil {
		return fmt.Errorf("ledger: list migration target %q: %w", dir, err)
	}
	if len(entries) != 0 {
		return fmt.Errorf("%w: %q contains %d entries; a fresh migration requires an empty directory",
			ErrMigrationTargetNotEmpty, dir, len(entries))
	}
	return nil
}

// executeMigration runs one migration attempt to a terminal state and
// records the outcome on the run.
func (l *Ledger) executeMigration(run *migrationRun) {
	rec := run.rec
	shard := rec.Shard

	destDB, err := pebble.Open(rec.NewDir, l.optionsForShard(shard, false))
	if err != nil {
		rec.Status = MigrationStatusFailed
		rec.LastError = "open target database: " + err.Error()
		_ = l.saveMigrationRecord(rec)
		run.finish(fmt.Errorf("ledger: open migration target %q: %w", rec.NewDir, err), rec)
		return
	}
	// On failure the destination handle is closed so a resumed attempt can
	// open the same directory (Pebble takes an exclusive directory lock).
	// On successful cutover ownership transfers to l.shards[shard].
	destOwns := true
	defer func() {
		if destOwns {
			_ = destDB.Close()
		}
	}()

	rec.Attempts++
	rec.Status = MigrationStatusCopying
	rec.Phase = "bulk-copy"
	rec.LastError = ""
	if err := l.saveMigrationRecord(rec); err != nil {
		destOwns = true
		rec.Status = MigrationStatusFailed
		rec.LastError = "persist migration state: " + err.Error()
		_ = l.saveMigrationRecord(rec)
		run.publish()
		run.finish(err, rec)
		return
	}
	run.publish()

	srcDB := l.shards[shard]
	keys, bytesCopied, err := copyLogicalDB(l.bgCtx, srcDB, destDB, func(keys, nbytes int64) {
		rec.KeysCopied = keys
		rec.BytesCopied = nbytes
		run.publish()
	})
	if err != nil {
		rec.Status = MigrationStatusFailed
		rec.Phase = "bulk-copy"
		rec.LastError = err.Error()
		_ = l.saveMigrationRecord(rec)
		run.publish()
		run.finish(fmt.Errorf("ledger: copy shard %d to %q: %w", shard, rec.NewDir, err), rec)
		return
	}
	rec.KeysCopied = keys
	rec.BytesCopied = bytesCopied
	if err := l.saveMigrationRecord(rec); err != nil {
		rec.Status = MigrationStatusFailed
		rec.LastError = "persist copy progress: " + err.Error()
		_ = l.saveMigrationRecord(rec)
		run.publish()
		run.finish(err, rec)
		return
	}
	run.publish()

	if err := l.cutoverMigration(run, destDB); err != nil {
		rec.Status = MigrationStatusFailed
		rec.Phase = "cutover"
		rec.LastError = err.Error()
		_ = l.saveMigrationRecord(rec)
		run.publish()
		run.finish(err, rec)
		return
	}

	// Cutover published the topology and swapped l.shards[shard] to destDB.
	destOwns = false

	now := time.Now().UTC()
	rec.Status = MigrationStatusCompleted
	rec.Phase = "completed"
	rec.CompletedAt = &now
	if run.removeOld.Load() {
		rec.RemoveOldDirectory = true
	}

	removeErr := error(nil)
	if rec.RemoveOldDirectory && !rec.OldDirRemoved {
		if err := l.removeOldShardDirectoryLocked(rec); err != nil {
			removeErr = err
			rec.LastError = "remove old directory: " + err.Error()
		} else {
			rec.OldDirRemoved = true
		}
	}
	if err := l.saveMigrationRecord(rec); err != nil {
		// The swap is already durable; report the persistence failure but
		// the migration itself completed.
		run.finish(fmt.Errorf("ledger: persist completed migration %q: %w", rec.ID, err), rec)
		return
	}
	run.publish()
	if removeErr != nil {
		run.finish(fmt.Errorf("ledger: shard %d swap completed at %q but removing old directory %q failed: %w",
			shard, rec.NewDir, rec.OldDir, removeErr), rec)
		return
	}
	run.finish(nil, rec)
}

// cutoverMigration performs the barrier-protected final synchronization and
// the atomic topology/handle switch. The topology rename is the crash commit
// point; everything before it is retryable without affecting the active
// ledger.
func (l *Ledger) cutoverMigration(run *migrationRun, destDB *pebble.DB) error {
	rec := run.rec
	shard := rec.Shard

	// Global barrier first (lock order: gate -> shard lease, matching every
	// transactional public method), then the exclusive shard lease which
	// drains ordinary single-shard writes and reads still using the old DB.
	l.gate.Lock()
	defer l.gate.Unlock()
	unlockShard := l.leaseShardWrite(shard)
	defer unlockShard()

	if err := l.bgCtx.Err(); err != nil {
		return err
	}

	// Bring any interrupted two-leg group to a terminal state on the
	// quiescent source so the copied image never contains a half group.
	if err := l.reconcileTransfers(l.bgCtx); err != nil {
		return fmt.Errorf("reconcile transfers before cutover: %w", err)
	}
	if err := l.reconcileOrders(l.bgCtx); err != nil {
		return fmt.Errorf("reconcile orders before cutover: %w", err)
	}
	if err := l.reconcileSweeps(l.bgCtx); err != nil {
		return fmt.Errorf("reconcile sweeps before cutover: %w", err)
	}
	if err := l.bgCtx.Err(); err != nil {
		return err
	}

	srcDB := l.shards[shard]

	// Final catch-up copy: the bulk round happened while traffic continued,
	// so this barrier-protected pass replicates every write committed since.
	if _, _, err := copyLogicalDB(l.bgCtx, srcDB, destDB, nil); err != nil {
		return fmt.Errorf("final catch-up copy: %w", err)
	}
	if err := verifyLogicalEqual(l.bgCtx, srcDB, destDB); err != nil {
		return fmt.Errorf("verify copied state: %w", err)
	}

	rec.Status = MigrationStatusCutover
	rec.Phase = "cutover"
	if err := l.saveMigrationRecord(rec); err != nil {
		return fmt.Errorf("persist cutover state: %w", err)
	}
	run.publish()

	// Atomically publish the new shard location.
	topo, err := loadTopology(l.fs, l.topologyPath)
	if err != nil {
		return err
	}
	if topo == nil {
		topo = &topologyManifest{Version: topologyManifestVersion}
	}
	topo.ensureLength(l.shardCount)
	topo.Shards[shard] = topologyShard{Index: shard, Dir: rec.NewDir}
	topo.UpdatedAt = time.Now().UTC()
	if err := publishTopology(l.fs, l.topologyPath, topo); err != nil {
		return err
	}

	// Switch the live handle and directory mirror. The write lease guarantees
	// no ledger operation is using oldDB anymore.
	oldDB := l.shards[shard]
	l.shards[shard] = destDB
	l.dirMu.Lock()
	l.shardDirs[shard] = rec.NewDir
	l.dirMu.Unlock()

	// Close the retired database so its directory locks and file handles are
	// released and the old directory can be removed. Close waits for Pebble
	// background work already scheduled on the old DB; this is the bounded
	// cutover downtime for the shard.
	if err := oldDB.Close(); err != nil {
		// The switch and topology publication are already durable. Keep the
		// warning in the record; old-directory cleanup/retries will surface it.
		rec.LastError = "close retired shard DB: " + err.Error()
	}
	return nil
}

// copyLogicalDB streams the complete visible logical keyspace of src into
// dst using synced batches. Values are copied verbatim, so the destination
// is a logically identical Pebble database. The operation is an upsert and
// safe to repeat for the same migration.
func copyLogicalDB(
	ctx context.Context,
	src, dst *pebble.DB,
	progress func(keys, bytes int64),
) (int64, int64, error) {
	snapshot := src.NewSnapshot()
	defer snapshot.Close()

	iter, err := snapshot.NewIter(nil)
	if err != nil {
		return 0, 0, fmt.Errorf("create source iterator: %w", err)
	}
	defer iter.Close()

	const (
		maxBatchKeys  = 2000
		maxBatchBytes = 8 << 20
	)

	batch := dst.NewBatch()
	batchClosed := false
	closeBatch := func() {
		if !batchClosed {
			_ = batch.Close()
			batchClosed = true
		}
	}
	defer closeBatch()

	flush := func() error {
		if batch.Count() == 0 {
			return nil
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			return fmt.Errorf("commit migration batch: %w", err)
		}
		if err := batch.Close(); err != nil {
			batchClosed = true
			return fmt.Errorf("close migration batch: %w", err)
		}
		batchClosed = true
		batch = dst.NewBatch()
		batchClosed = false
		return nil
	}

	var keys, totalBytes int64
	batchKeys := 0
	batchBytes := 0

	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return keys, totalBytes, err
		}
		key := append([]byte(nil), iter.Key()...)
		value := append([]byte(nil), iter.Value()...)
		if err := batch.Set(key, value, pebble.Sync); err != nil {
			return keys, totalBytes, fmt.Errorf("stage key %q: %w", key, err)
		}
		keys++
		entryBytes := len(key) + len(value)
		totalBytes += int64(entryBytes)
		batchKeys++
		batchBytes += entryBytes
		if batchKeys >= maxBatchKeys || batchBytes >= maxBatchBytes {
			if err := flush(); err != nil {
				return keys, totalBytes, err
			}
			batchKeys = 0
			batchBytes = 0
			if progress != nil {
				progress(keys, totalBytes)
			}
		}
	}
	if err := iter.Error(); err != nil {
		return keys, totalBytes, fmt.Errorf("scan source shard: %w", err)
	}
	if batch.Count() > 0 {
		if err := batch.Commit(pebble.Sync); err != nil {
			return keys, totalBytes, fmt.Errorf("commit final migration batch: %w", err)
		}
	}
	_ = batch.Close()
	batchClosed = true
	if progress != nil {
		progress(keys, totalBytes)
	}
	return keys, totalBytes, nil
}

// verifyLogicalEqual compares the complete logical contents of two shards
// with a merge-style ordered scan.
func verifyLogicalEqual(ctx context.Context, a, b *pebble.DB) error {
	ia, err := a.NewIter(nil)
	if err != nil {
		return fmt.Errorf("iterator over source: %w", err)
	}
	defer ia.Close()
	ib, err := b.NewIter(nil)
	if err != nil {
		return fmt.Errorf("iterator over destination: %w", err)
	}
	defer ib.Close()

	validA := ia.First()
	validB := ib.First()
	for validA && validB {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !bytes.Equal(ia.Key(), ib.Key()) {
			return fmt.Errorf("key mismatch at %q vs %q", ia.Key(), ib.Key())
		}
		if !bytes.Equal(ia.Value(), ib.Value()) {
			return fmt.Errorf("value mismatch at key %q", ia.Key())
		}
		validA = ia.Next()
		validB = ib.Next()
	}
	if validA || validB {
		if validA {
			return fmt.Errorf("destination is missing trailing source key %q", ia.Key())
		}
		return fmt.Errorf("destination has extra trailing key %q", ib.Key())
	}
	if err := ia.Error(); err != nil {
		return fmt.Errorf("source verification scan: %w", err)
	}
	if err := ib.Error(); err != nil {
		return fmt.Errorf("destination verification scan: %w", err)
	}
	return nil
}

// removeOldShardDirectoryLocked deletes the retired shard directory recorded
// in rec and fsyncs its parent. It refuses to remove the ledger root, the
// shard root or the new target. Callers may hold migMu; the method does not
// take it.
func (l *Ledger) removeOldShardDirectoryLocked(rec *ShardMigration) error {
	oldDir := rec.OldDir
	if oldDir == "" {
		return fmt.Errorf("migration %q has no old directory", rec.ID)
	}
	if oldDir == l.root || oldDir == l.shardRoot || oldDir == rec.NewDir {
		return fmt.Errorf("refuse to remove unsafe old shard directory %q", oldDir)
	}
	if !pathExists(l.fs, oldDir) {
		return nil
	}
	if err := l.fs.RemoveAll(oldDir); err != nil {
		return fmt.Errorf("remove old shard directory %q: %w", oldDir, err)
	}
	if err := syncDirectory(l.fs, l.fs.PathDir(oldDir)); err != nil {
		return fmt.Errorf("sync parent of old shard directory %q: %w", oldDir, err)
	}
	return nil
}

// RemoveOldShardDirectory deletes the previous directory of a completed
// migration after operator verification. It is idempotent: removing an
// already-absent directory succeeds and marks the record.
func (l *Ledger) RemoveOldShardDirectory(ctx context.Context, migrationID string) (*ShardMigration, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if migrationID == "" {
		return nil, fmt.Errorf("%w: migration ID is empty", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rec, err := readJSONFile[ShardMigration](l.fs, l.migrationRecordPath(migrationID))
	if err != nil {
		if pathExists(l.fs, l.migrationRecordPath(migrationID)) {
			return nil, fmt.Errorf("ledger: read migration %q: %w", migrationID, err)
		}
		return nil, fmt.Errorf("%w: %q", ErrMigrationNotFound, migrationID)
	}
	if err := l.removeOldShardDirectoryLocked(rec); err != nil {
		return rec, err
	}
	rec.OldDirRemoved = true
	if err := l.saveMigrationRecord(rec); err != nil {
		return rec, err
	}
	return rec, nil
}

// PurgeOldShardDirectory is an alias for RemoveOldShardDirectory.
func (l *Ledger) PurgeOldShardDirectory(ctx context.Context, migrationID string) (*ShardMigration, error) {
	return l.RemoveOldShardDirectory(ctx, migrationID)
}

// DeleteOldShardDirectory is an alias for RemoveOldShardDirectory.
func (l *Ledger) DeleteOldShardDirectory(ctx context.Context, migrationID string) (*ShardMigration, error) {
	return l.RemoveOldShardDirectory(ctx, migrationID)
}

// GetShardMigration returns the durable record for one migration ID.
func (l *Ledger) GetShardMigration(ctx context.Context, id string) (*ShardMigration, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: migration ID is empty", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path := l.migrationRecordPath(id)
	rec, err := readJSONFile[ShardMigration](l.fs, path)
	if err != nil {
		if pathExists(l.fs, path) {
			return nil, fmt.Errorf("ledger: read migration %q: %w", id, err)
		}
		return nil, fmt.Errorf("%w: %q", ErrMigrationNotFound, id)
	}
	rec.mirrorAliases()
	return rec, nil
}

// MigrationStatus is an alias for GetShardMigration.
func (l *Ledger) MigrationStatus(ctx context.Context, id string) (*ShardMigration, error) {
	return l.GetShardMigration(ctx, id)
}

// ShardMigrationStatus is an alias for GetShardMigration.
func (l *Ledger) ShardMigrationStatus(ctx context.Context, id string) (*ShardMigration, error) {
	return l.GetShardMigration(ctx, id)
}

// ListShardMigrations returns every durable migration record, sorted by
// creation time and then ID.
func (l *Ledger) ListShardMigrations(ctx context.Context) ([]*ShardMigration, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := l.fs.List(l.migRoot)
	if err != nil {
		return nil, fmt.Errorf("ledger: list migrations: %w", err)
	}
	records := make([]*ShardMigration, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasSuffix(entry, migrationRecordSuffix) {
			continue
		}
		rec, err := readJSONFile[ShardMigration](l.fs, l.fs.PathJoin(l.migRoot, entry))
		if err != nil {
			return nil, fmt.Errorf("ledger: read migration record %q: %w", entry, err)
		}
		rec.mirrorAliases()
		records = append(records, rec)
	}
	sort.Slice(records, func(i, j int) bool {
		if records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].ID < records[j].ID
		}
		return records[i].CreatedAt.Before(records[j].CreatedAt)
	})
	return records, nil
}

// Migrations is an alias for ListShardMigrations.
func (l *Ledger) Migrations(ctx context.Context) ([]*ShardMigration, error) {
	return l.ListShardMigrations(ctx)
}

// ShardLocation returns the current directory and whether the shard has a
// completed relocation on record. It is a convenience for operators and
// tests that need the effective storage path.
func (l *Ledger) ShardLocation(shard ShardID) (string, error) {
	return l.ShardDirectory(shard)
}

// MigrateShardAtRoot opens the ledger at root, performs one positional
// shard migration and closes the ledger. It is intended for administrative
// one-shot use and tooling; the online service should use the Ledger method
// so business traffic continues during the copy.
func MigrateShardAtRoot(root string, shard ShardID, newDir string, cfg *Config) (*ShardMigration, error) {
	l, err := Open(root, cfg)
	if err != nil {
		return nil, err
	}
	defer func() { _ = l.Close() }()
	return l.MigrateShard(context.Background(), shard, newDir)
}

// MigrateShard is the package-level one-shot form of the online relocation:
// it opens the ledger rooted at root (with an optional config), migrates
// shard to newDir and closes the ledger. Long-running services should call
// (*Ledger).MigrateShard so traffic is served throughout the copy.
func MigrateShard(root string, shard ShardID, newDir string, cfgs ...*Config) (*ShardMigration, error) {
	var cfg *Config
	if len(cfgs) > 0 {
		cfg = cfgs[0]
	}
	return MigrateShardAtRoot(root, shard, newDir, cfg)
}
