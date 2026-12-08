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

// tornTailFS wraps the default filesystem and tears the next WAL write for
// shard 1 that contains the deliberately incomplete transfer. The partial
// prefix is persisted and the write returns an error, approximating a process
// crash while the last WAL write unit was only partially written.
type tornTailFS struct {
	vfs.FS
}

func (fs *tornTailFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	if strings.Contains(name, "shard-01") && strings.HasSuffix(name, ".log") {
		return &tornTailFile{File: file}, nil
	}
	return file, nil
}

type tornTailFile struct {
	vfs.File
	torn bool
}

func (f *tornTailFile) Write(p []byte) (int, error) {
	if !f.torn &&
		bytes.Contains(p, []byte("bad-transfer")) &&
		bytes.Contains(p, []byte(`"role":"destination"`)) {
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
	return f.File.Write(p)
}

func TestTornWALTailKeepsAcknowledgedFreezeAndReconcilesTransfer(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	fs := &tornTailFS{FS: vfs.Default}

	l, err := Open(root, &Config{ShardCount: 2, FS: fs})
	require.NoError(t, err)

	require.NoError(t, l.CreateAccount(ctx, AccountRef{Shard: 0, Account: "alice"}, 1000))
	require.NoError(t, l.CreateAccount(ctx, AccountRef{Shard: 1, Account: "bob"}, 0))

	good, err := l.Transfer(ctx, TransferRequest{
		ID:     "good-transfer",
		From:   AccountRef{Shard: 0, Account: "alice"},
		To:     AccountRef{Shard: 1, Account: "bob"},
		Amount: 100,
	})
	require.NoError(t, err)
	require.Equal(t, int64(900), mustLedgerBalance(t, l, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l, 1, "bob"))

	// This freeze is successfully acknowledged before the later WAL damage.
	freeze, err := l.CreateFreeze(ctx, "audit-before-torn-wal")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalanceInternal(t, freeze, 0, "alice"))
	require.Equal(t, int64(100), mustFrozenBalanceInternal(t, freeze, 1, "bob"))
	frozenGood, err := freeze.Transfer("good-transfer")
	require.NoError(t, err)
	require.Equal(t, good.ID, frozenGood.ID)
	require.NoError(t, freeze.Close())

	// Arrange the failure window for "bad-transfer": the source leg is fully
	// committed in shard 0, while the destination commit's final WAL unit in
	// shard 1 is torn by the filesystem wrapper. Pebble treats a commit WAL
	// failure as fatal through its logger; the ledger logger panics so the
	// test can recover the simulated crashed process boundary.
	now := time.Now().UTC()
	sourceLeg := &TransferLeg{
		ID:           "bad-transfer",
		Sequence:     2,
		Role:         "source",
		Shard:        0,
		Account:      "alice",
		OtherShard:   1,
		OtherAccount: "bob",
		Amount:       50,
		Delta:        -50,
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}
	require.NoError(t, l.commitLeg(l.shards[0], "alice", 850, sourceLeg))

	destinationLeg := &TransferLeg{
		ID:           "bad-transfer",
		Sequence:     2,
		Role:         "destination",
		Shard:        1,
		Account:      "bob",
		OtherShard:   0,
		OtherAccount: "alice",
		Amount:       50,
		Delta:        50,
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}
	require.Panics(t, func() {
		_ = l.commitLeg(l.shards[1], "bob", 150, destinationLeg)
	})

	// The damaged process is gone. Closing may report the injected WAL error;
	// the test cares about recovery from the persisted partial tail.
	_ = l.Close()

	// Reopen with the normal filesystem. Pebble must tolerate the partial
	// newest WAL tail, and ledger reconciliation must undo the sole committed
	// source leg so the transfer is not one-sided.
	reopened, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()

	// The previously acknowledged named freeze is still openable and readable.
	view, err := reopened.OpenFreeze("audit-before-torn-wal")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalanceInternal(t, view, 0, "alice"))
	require.Equal(t, int64(100), mustFrozenBalanceInternal(t, view, 1, "bob"))
	_, err = view.Transfer("bad-transfer")
	require.ErrorIs(t, err, ErrTransferNotFound)
	require.NoError(t, view.Close())

	require.Equal(t, int64(900), mustLedgerBalance(t, reopened, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, reopened, 1, "bob"))

	status, err := reopened.TransferStatus(ctx, "bad-transfer")
	require.NoError(t, err)
	require.Equal(t, transferStateAborted, status.State)

	// The freeze remains independently reopenable through the standalone API.
	standalone, err := OpenFreeze(root, "audit-before-torn-wal")
	require.NoError(t, err)
	require.Equal(t, int64(100), mustFrozenBalanceInternal(t, standalone, 1, "bob"))
	require.NoError(t, standalone.Close())

	// A further restart preserves the reconciled, non-one-sided state.
	require.NoError(t, reopened.Close())
	third, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = third.Close() }()
	require.Equal(t, int64(900), mustLedgerBalance(t, third, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, third, 1, "bob"))
	status, err = third.TransferStatus(ctx, "bad-transfer")
	require.NoError(t, err)
	require.Equal(t, transferStateAborted, status.State)
}

func mustLedgerBalance(t *testing.T, l *Ledger, shard int, account string) int64 {
	t.Helper()
	balance, err := l.Balance(context.Background(), AccountRef{Shard: ShardID(shard), Account: account})
	require.NoError(t, err)
	return balance
}

func mustFrozenBalanceInternal(t *testing.T, v *FreezeView, shard int, account string) int64 {
	t.Helper()
	balance, err := v.BalanceAt(shard, account)
	require.NoError(t, err)
	return balance
}
