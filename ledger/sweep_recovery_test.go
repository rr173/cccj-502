package ledger

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

// sweepTornFS wraps the default filesystem and tears the next WAL write on
// shardSubstr whose payload contains all of markers.
type sweepTornFS struct {
	vfs.FS
	shardSubstr string
	markers     []string
}

func (fs *sweepTornFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	if strings.Contains(name, fs.shardSubstr) && strings.HasSuffix(name, ".log") {
		return &sweepTornFile{File: file, markers: fs.markers}, nil
	}
	return file, nil
}

type sweepTornFile struct {
	vfs.File
	markers []string
	torn    bool
}

func (f *sweepTornFile) Write(p []byte) (int, error) {
	if !f.torn {
		matched := true
		for _, marker := range f.markers {
			if !bytes.Contains(p, []byte(marker)) {
				matched = false
				break
			}
		}
		if matched {
			f.torn = true
			cut := len(p) / 2
			if cut <= 0 {
				cut = len(p)
			}
			n, err := f.File.Write(p[:cut])
			if err != nil {
				return n, err
			}
			return n, io.ErrUnexpectedEOF
		}
	}
	return f.File.Write(p)
}

func newSweepRecoveryLedger(t *testing.T, shards int, fs vfs.FS) (*Ledger, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "books")
	l, err := Open(root, &Config{ShardCount: shards, FS: fs})
	require.NoError(t, err)
	return l, root
}

// TestSweepTornWALAfterSomeSourceShardsRollsBackWholeSweep covers the
// all-or-nothing requirement when the process dies after one or more source
// shard batches committed durably but a later source shard's WAL tail is torn.
// Reopen must reverse every committed source leg; the sweep then resends
// exactly once.
func TestSweepTornWALAfterSomeSourceShardsRollsBackWholeSweep(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	// shard 1 hosts store-b, whose source batch is the one torn.
	fs := &sweepTornFS{
		FS:          vfs.Default,
		shardSubstr: "shard-01",
		markers:     []string{"sweep-torn-1", `"role":"source"`},
	}

	l, err := Open(root, &Config{ShardCount: 3, FS: fs})
	require.NoError(t, err)

	a := AccountRef{Shard: 0, Account: "store-a"}
	b := AccountRef{Shard: 1, Account: "store-b"}
	hq := AccountRef{Shard: 2, Account: "hq"}
	require.NoError(t, l.CreateAccount(ctx, a, 1000))
	require.NoError(t, l.CreateAccount(ctx, b, 400))
	require.NoError(t, l.CreateAccount(ctx, hq, 0))

	// A previously confirmed sweep survives the later damage.
	first, err := l.Sweep(ctx, SweepRequest{
		ID:          "sweep-before",
		Sources:     []AccountRef{a, b},
		Destination: hq,
	})
	require.NoError(t, err)
	require.Equal(t, int64(1400), first.Total)
	require.Equal(t, int64(0), mustLedgerBalance(t, l, 0, "store-a"))
	require.Equal(t, int64(0), mustLedgerBalance(t, l, 1, "store-b"))
	require.Equal(t, int64(1400), mustLedgerBalance(t, l, 2, "hq"))

	freeze, err := l.CreateFreeze(ctx, "sweep-audit-before")
	require.NoError(t, err)
	frozen, err := freeze.Sweep("sweep-before")
	require.NoError(t, err)
	require.Equal(t, int64(1400), frozen.Total)
	require.NoError(t, freeze.Close())

	// Refill the stores so the interrupted sweep has money to move.
	_, err = l.Deposit(ctx, a, 800)
	require.NoError(t, err)
	_, err = l.Deposit(ctx, b, 300)
	require.NoError(t, err)

	req := SweepRequest{
		ID:          "sweep-torn-1",
		Sources:     []AccountRef{a, b},
		Destination: hq,
		Memo:        []byte("interrupted"),
	}
	// The shard-0 source batch commits; the shard-1 source batch is torn.
	// Pebble treats the WAL failure as fatal; the ledger logger panics,
	// modeling the crashed process.
	require.Panics(t, func() {
		_, _ = l.Sweep(ctx, req)
	})
	_ = l.Close()

	// Reopen with the normal filesystem. Pebble drops the partial tail;
	// ledger reconciliation reverses the sole committed source leg.
	l2, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	require.Equal(t, int64(800), mustLedgerBalance(t, l2, 0, "store-a"))
	require.Equal(t, int64(300), mustLedgerBalance(t, l2, 1, "store-b"))
	require.Equal(t, int64(1400), mustLedgerBalance(t, l2, 2, "hq"))

	status, err := l2.SweepStatus(ctx, "sweep-torn-1")
	require.NoError(t, err)
	require.Equal(t, transferStateAborted, status.State)

	// The earlier confirmed sweep and freeze are untouched.
	kept, err := l2.GetSweep(ctx, "sweep-before")
	require.NoError(t, err)
	require.Equal(t, int64(1400), kept.Total)
	view, err := l2.OpenFreeze("sweep-audit-before")
	require.NoError(t, err)
	_, err = view.Sweep("sweep-torn-1")
	require.ErrorIs(t, err, ErrSweepNotFound)
	require.NoError(t, view.Close())

	// Resend the original request: it now applies exactly once.
	record, err := l2.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(1100), record.Total)
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 0, "store-a"))
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 1, "store-b"))
	require.Equal(t, int64(2500), mustLedgerBalance(t, l2, 2, "hq"))

	// Another resend returns the same result and moves nothing twice.
	again, err := l2.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, record.Sequence, again.Sequence)
	require.Equal(t, int64(2500), mustLedgerBalance(t, l2, 2, "hq"))

	// A further restart preserves the reconciled state and one result.
	require.NoError(t, l2.Close())
	l3, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)
	defer func() { _ = l3.Close() }()
	require.Equal(t, int64(2500), mustLedgerBalance(t, l3, 2, "hq"))
	final, err := l3.GetSweep(ctx, "sweep-torn-1")
	require.NoError(t, err)
	require.Equal(t, int64(1100), final.Total)
	// Only the two sweeps ever produced complete records.
	sweeps, err := l3.scanSweepGroups(ctx)
	require.NoError(t, err)
	require.Contains(t, sweeps, "sweep-before")
	require.Contains(t, sweeps, "sweep-torn-1")
	for shard, leg := range sweeps["sweep-torn-1"] {
		_ = shard
		require.Equal(t, transferStateCommitted, leg.State, "re-sent sweep must be committed on shard %d", shard)
	}
}

// TestSweepTornWALAtDestinationKeepsNoDebits covers the window where every
// source shard committed its debit batch but the headquarters credit batch is
// torn. Reopen must reverse all source debits so the freeze cannot show any
// sweep debit without the matching headquarters credit.
func TestSweepTornWALAtDestinationKeepsNoDebits(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	fs := &sweepTornFS{
		FS:          vfs.Default,
		shardSubstr: "shard-02",
		markers:     []string{"sweep-torn-dest", `"role":"destination"`},
	}

	l, err := Open(root, &Config{ShardCount: 3, FS: fs})
	require.NoError(t, err)

	a := AccountRef{Shard: 0, Account: "store-a"}
	b := AccountRef{Shard: 1, Account: "store-b"}
	hq := AccountRef{Shard: 2, Account: "hq"}
	require.NoError(t, l.CreateAccount(ctx, a, 1000))
	require.NoError(t, l.CreateAccount(ctx, b, 500))
	require.NoError(t, l.CreateAccount(ctx, hq, 7))

	req := SweepRequest{
		ID:          "sweep-torn-dest",
		Sources:     []AccountRef{a, b},
		Destination: hq,
	}
	require.Panics(t, func() {
		_, _ = l.Sweep(ctx, req)
	})
	_ = l.Close()

	l2, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	// No debit survived and the headquarters was never credited.
	require.Equal(t, int64(1000), mustLedgerBalance(t, l2, 0, "store-a"))
	require.Equal(t, int64(500), mustLedgerBalance(t, l2, 1, "store-b"))
	require.Equal(t, int64(7), mustLedgerBalance(t, l2, 2, "hq"))

	// A freeze taken after recovery shows no trace of the failed sweep.
	view, err := l2.CreateFreeze(ctx, "post-recovery")
	require.NoError(t, err)
	_, err = view.Sweep("sweep-torn-dest")
	require.ErrorIs(t, err, ErrSweepNotFound)
	sweeps, err := view.Sweeps()
	require.NoError(t, err)
	require.Empty(t, sweeps)
	require.Equal(t, int64(1000), mustFrozenBalanceInternal(t, view, 0, "store-a"))
	require.Equal(t, int64(7), mustFrozenBalanceInternal(t, view, 2, "hq"))
	require.NoError(t, view.Close())

	// Resend applies the full collection once.
	record, err := l2.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(1500), record.Total)
	require.Equal(t, int64(1507), mustLedgerBalance(t, l2, 2, "hq"))
}

// TestSweepCompleteButAnswerLostSurvivesRestart covers the branch where all
// shard batches committed durably but the process exited before the caller got
// the answer. Recovery keeps the complete group; the resend returns the
// original result without a second application.
func TestSweepCompleteButAnswerLostSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	l, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)

	a := AccountRef{Shard: 0, Account: "store-a"}
	b := AccountRef{Shard: 1, Account: "store-b"}
	hq := AccountRef{Shard: 2, Account: "hq"}
	require.NoError(t, l.CreateAccount(ctx, a, 1000))
	require.NoError(t, l.CreateAccount(ctx, b, 600))
	require.NoError(t, l.CreateAccount(ctx, hq, 0))

	now := time.Now().UTC()
	sequence := l.sequence.Add(1)
	total := int64(1600)
	sourceShards := []int{0, 1}
	sourceAccounts := []AccountRef{a, b}
	memo := []byte("answer lost")

	sourceLeg0 := &SweepLeg{
		ID: "sweep-lost-answer", Sequence: sequence, Shard: 0, Role: sweepRoleSource,
		Entries:      []SweepLegEntry{{Shard: 0, Account: "store-a", Amount: 1000, Delta: -1000}},
		SourceShards: sourceShards, SourceAccounts: sourceAccounts, Destination: hq,
		DestinationShard: 2, Total: total, Memo: memo,
		State: transferStateCommitted, UpdatedAt: now,
	}
	sourceLeg1 := &SweepLeg{
		ID: "sweep-lost-answer", Sequence: sequence, Shard: 1, Role: sweepRoleSource,
		Entries:      []SweepLegEntry{{Shard: 1, Account: "store-b", Amount: 600, Delta: -600}},
		SourceShards: sourceShards, SourceAccounts: sourceAccounts, Destination: hq,
		DestinationShard: 2, Total: total, Memo: memo,
		State: transferStateCommitted, UpdatedAt: now,
	}
	destinationLeg := &SweepLeg{
		ID: "sweep-lost-answer", Sequence: sequence, Shard: 2, Role: sweepRoleDestination,
		Entries:      []SweepLegEntry{{Shard: 2, Account: "hq", Amount: total, Delta: total}},
		SourceShards: sourceShards, SourceAccounts: sourceAccounts, Destination: hq,
		DestinationShard: 2, Total: total, Memo: memo,
		State: transferStateCommitted, UpdatedAt: now,
	}
	require.NoError(t, l.commitSweepDestination(l.shards[0], "store-a", 0, sourceLeg0))
	require.NoError(t, l.commitSweepDestination(l.shards[1], "store-b", 0, sourceLeg1))
	require.NoError(t, l.commitSweepDestination(l.shards[2], "hq", total, destinationLeg))

	require.NoError(t, l.Close())

	l2, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 0, "store-a"))
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 1, "store-b"))
	require.Equal(t, int64(1600), mustLedgerBalance(t, l2, 2, "hq"))

	req := SweepRequest{
		ID: "sweep-lost-answer", Sources: []AccountRef{a, b}, Destination: hq, Memo: memo,
	}
	record, err := l2.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, sequence, record.Sequence)
	require.Equal(t, int64(1600), record.Total)
	// Resending changes nothing.
	require.Equal(t, int64(1600), mustLedgerBalance(t, l2, 2, "hq"))
}

// TestSweepConflictAfterInterruptedAttempt ensures reusing a sweep ID for a
// different account set is refused even when the prior attempt crashed and was
// reconciled to aborted legs.
func TestSweepConflictAfterInterruptedAttempt(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	fs := &sweepTornFS{
		FS:          vfs.Default,
		shardSubstr: "shard-01",
		markers:     []string{"sweep-conflict-torn", `"role":"source"`},
	}

	l, err := Open(root, &Config{ShardCount: 3, FS: fs})
	require.NoError(t, err)

	a := AccountRef{Shard: 0, Account: "store-a"}
	b := AccountRef{Shard: 1, Account: "store-b"}
	c := AccountRef{Shard: 1, Account: "store-c"}
	hq := AccountRef{Shard: 2, Account: "hq"}
	hq2 := AccountRef{Shard: 2, Account: "hq2"}
	require.NoError(t, l.CreateAccount(ctx, a, 100))
	require.NoError(t, l.CreateAccount(ctx, b, 100))
	require.NoError(t, l.CreateAccount(ctx, c, 100))
	require.NoError(t, l.CreateAccount(ctx, hq, 0))
	require.NoError(t, l.CreateAccount(ctx, hq2, 0))

	require.Panics(t, func() {
		_, _ = l.Sweep(ctx, SweepRequest{
			ID: "sweep-conflict-torn", Sources: []AccountRef{a, b}, Destination: hq,
		})
	})
	_ = l.Close()

	l2, err := Open(root, &Config{ShardCount: 3})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l2.Close() })

	// Same ID, different source set: rejected, nothing applied.
	_, err = l2.Sweep(ctx, SweepRequest{
		ID: "sweep-conflict-torn", Sources: []AccountRef{a, c}, Destination: hq,
	})
	require.ErrorIs(t, err, ErrSweepIDConflict)
	// Same ID, different destination: rejected too.
	_, err = l2.Sweep(ctx, SweepRequest{
		ID: "sweep-conflict-torn", Sources: []AccountRef{a, b}, Destination: hq2,
	})
	require.ErrorIs(t, err, ErrSweepIDConflict)
	require.Equal(t, int64(100), mustLedgerBalance(t, l2, 0, "store-a"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l2, 1, "store-b"))
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 2, "hq"))

	// The original request can still be retried and succeeds once.
	record, err := l2.Sweep(ctx, SweepRequest{
		ID: "sweep-conflict-torn", Sources: []AccountRef{a, b}, Destination: hq,
	})
	require.NoError(t, err)
	require.Equal(t, int64(200), record.Total)
}
