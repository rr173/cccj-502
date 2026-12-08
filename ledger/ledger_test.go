package ledger_test

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/ledger"
	"github.com/stretchr/testify/require"
)

func testConfig() *ledger.Config {
	return &ledger.Config{
		ShardCount: 2,
		NewDBOptions: func(shard int) *pebble.Options {
			return &pebble.Options{
				MemTableSize: 256 << 10,
				CompactionConcurrencyRange: func() (int, int) {
					return 1, 4
				},
			}
		},
	}
}

func newTestLedger(t *testing.T) (*ledger.Ledger, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "books")
	l, err := ledger.Open(root, testConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, root
}

func ref(shard int, account string) ledger.AccountRef {
	return ledger.AccountRef{Shard: ledger.ShardID(shard), Account: account}
}

func requireFreezeConservation(t *testing.T, view *ledger.FreezeView, accountsPerShard int, initial int64) {
	t.Helper()
	total := int64(0)
	for shard := 0; shard < view.ShardCount(); shard++ {
		balances, err := view.AccountBalances(ledger.ShardID(shard))
		require.NoError(t, err)
		for account := 0; account < accountsPerShard; account++ {
			balance, ok := balances[fmt.Sprintf("acct-%d", account)]
			require.True(t, ok, "missing account shard=%d account=acct-%d", shard, account)
			total += balance
		}
	}
	require.Equal(t, int64(view.ShardCount())*int64(accountsPerShard)*initial, total)

	transfers, err := view.Transfers()
	require.NoError(t, err)
	for _, transfer := range transfers {
		require.Equal(t, "committed", transfer.State)
		require.NotZero(t, transfer.Amount)
	}
}

func TestNamedFreezeTransferAtomicityRestartAndReopen(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")

	openLedger := func() *ledger.Ledger {
		l, err := ledger.Open(root, &ledger.Config{ShardCount: 2})
		require.NoError(t, err)
		return l
	}

	l := openLedger()
	require.NoError(t, l.CreateAccount(ctx, ref(0, "alice"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "bob"), 0))

	first, err := l.Transfer(ctx, ledger.TransferRequest{
		ID:     "transfer-1",
		From:   ref(0, "alice"),
		To:     ref(1, "bob"),
		Amount: 100,
		Memo:   []byte("first"),
	})
	require.NoError(t, err)
	require.Equal(t, "transfer-1", first.ID)
	require.Equal(t, int64(900), mustBalance(t, l, ref(0, "alice")))
	require.Equal(t, int64(100), mustBalance(t, l, ref(1, "bob")))

	freeze, err := l.CreateFreeze(ctx, "audit-2026-01")
	require.NoError(t, err)
	require.Equal(t, "audit-2026-01", freeze.Name())
	require.Equal(t, 2, freeze.ShardCount())
	require.Equal(t, int64(900), mustFrozenBalance(t, freeze, 0, "alice"))
	require.Equal(t, int64(100), mustFrozenBalance(t, freeze, 1, "bob"))

	frozenTransfers, err := freeze.Transfers()
	require.NoError(t, err)
	require.Len(t, frozenTransfers, 1)
	require.Equal(t, first.ID, frozenTransfers[0].ID)
	require.Equal(t, first.Memo, frozenTransfers[0].Memo)

	frozenOne, err := freeze.Transfer("transfer-1")
	require.NoError(t, err)
	require.Equal(t, first.Amount, frozenOne.Amount)
	_, err = freeze.Transfer("missing-transfer")
	require.ErrorIs(t, err, ledger.ErrTransferNotFound)
	require.NoError(t, freeze.Close())

	// Writes after publication must not change the immutable freeze.
	second, err := l.Transfer(ctx, ledger.TransferRequest{
		ID:     "transfer-2",
		From:   ref(0, "alice"),
		To:     ref(1, "bob"),
		Amount: 50,
	})
	require.NoError(t, err)
	require.Equal(t, "transfer-2", second.ID)
	require.Equal(t, int64(850), mustBalance(t, l, ref(0, "alice")))
	require.Equal(t, int64(150), mustBalance(t, l, ref(1, "bob")))

	// Duplicate publication and unknown names have stable errors.
	_, err = l.CreateFreeze(ctx, "audit-2026-01")
	require.ErrorIs(t, err, ledger.ErrFreezeExists)
	_, err = l.OpenFreeze("does-not-exist")
	require.ErrorIs(t, err, ledger.ErrFreezeNotFound)
	_, err = l.CreateFreeze(ctx, "../escape")
	require.ErrorIs(t, err, ledger.ErrInvalidName)

	require.NoError(t, l.Close())

	// Exit and restart the active ledger. The named view is reopened through
	// the ledger and through a standalone audit opener.
	l2 := openLedger()
	defer func() { _ = l2.Close() }()
	require.Equal(t, int64(850), mustBalance(t, l2, ref(0, "alice")))
	require.Equal(t, int64(150), mustBalance(t, l2, ref(1, "bob")))

	reopened, err := l2.OpenFreeze("audit-2026-01")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalance(t, reopened, 0, "alice"))
	require.Equal(t, int64(100), mustFrozenBalance(t, reopened, 1, "bob"))
	reopenedTransfers, err := reopened.Transfers()
	require.NoError(t, err)
	require.Len(t, reopenedTransfers, 1)
	require.Equal(t, "transfer-1", reopenedTransfers[0].ID)

	// A second handle on the same named view shares the durable session.
	secondHandle, err := l2.OpenFreeze("audit-2026-01")
	require.NoError(t, err)
	require.Equal(t, int64(100), mustFrozenBalance(t, secondHandle, 1, "bob"))
	require.NoError(t, secondHandle.Close())
	require.NoError(t, reopened.Close())

	standalone, err := ledger.OpenFreeze(root, "audit-2026-01")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalance(t, standalone, 0, "alice"))
	require.NoError(t, standalone.Close())

	infos, err := l2.ListFreezes(ctx)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	require.Equal(t, "audit-2026-01", infos[0].Name)

	// Reopening the same name repeatedly after closing works.
	for i := 0; i < 3; i++ {
		v, err := l2.OpenAuditFreeze("audit-2026-01")
		require.NoError(t, err)
		_, err = v.Transfer("transfer-1")
		require.NoError(t, err)
		require.NoError(t, v.Close())
	}
}

func TestDeleteFreezeIsIndependent(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "alice"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "bob"), 0))

	_, err := l.Transfer(ctx, ledger.TransferRequest{
		ID: "t1", From: ref(0, "alice"), To: ref(1, "bob"), Amount: 100,
	})
	require.NoError(t, err)
	alpha, err := l.CreateFreeze(ctx, "alpha")
	require.NoError(t, err)
	require.NoError(t, alpha.Close())

	_, err = l.Transfer(ctx, ledger.TransferRequest{
		ID: "t2", From: ref(0, "alice"), To: ref(1, "bob"), Amount: 200,
	})
	require.NoError(t, err)
	beta, err := l.CreateFreeze(ctx, "beta")
	require.NoError(t, err)
	require.Equal(t, int64(700), mustFrozenBalance(t, beta, 0, "alice"))
	require.Equal(t, int64(300), mustFrozenBalance(t, beta, 1, "bob"))
	require.NoError(t, beta.Close())

	require.NoError(t, l.DeleteFreeze("alpha"))
	_, err = l.OpenFreeze("alpha")
	require.ErrorIs(t, err, ledger.ErrFreezeNotFound)
	_, err = ledger.OpenFreeze(filepath.Join(filepath.Dir(l.Root()), "books"), "alpha")
	require.ErrorIs(t, err, ledger.ErrFreezeNotFound)

	// Beta and the active ledger are unchanged by deleting alpha.
	betaAgain, err := l.OpenFreeze("beta")
	require.NoError(t, err)
	require.Equal(t, int64(700), mustFrozenBalance(t, betaAgain, 0, "alice"))
	require.Equal(t, int64(300), mustFrozenBalance(t, betaAgain, 1, "bob"))
	require.NoError(t, betaAgain.Close())

	_, err = l.Deposit(ctx, ref(0, "alice"), 50)
	require.NoError(t, err)
	require.Equal(t, int64(750), mustBalance(t, l, ref(0, "alice")))

	require.NoError(t, l.DeleteAuditFreeze("beta"))
	infos, err := l.ListAuditFreezes(ctx)
	require.NoError(t, err)
	require.Empty(t, infos)

	// Active ledger remains fully usable after every freeze is deleted.
	require.Equal(t, int64(750), mustBalance(t, l, ref(0, "alice")))
	_, err = l.Transfer(ctx, ledger.TransferRequest{
		ID: "t3", From: ref(0, "alice"), To: ref(1, "bob"), Amount: 25,
	})
	require.NoError(t, err)
	require.Equal(t, int64(725), mustBalance(t, l, ref(0, "alice")))
	require.Equal(t, int64(325), mustBalance(t, l, ref(1, "bob")))
}

func TestConcurrentWritersAuditReadersAndCompactions(t *testing.T) {
	ctx := context.Background()
	l, root := newTestLedger(t)

	const accountsPerShard = 8
	const initialBalance int64 = 1_000_000
	for shard := 0; shard < 2; shard++ {
		for account := 0; account < accountsPerShard; account++ {
			require.NoError(t, l.CreateAccount(ctx, ref(shard, fmt.Sprintf("acct-%d", account)), initialBalance))
		}
	}

	writerCount := 8
	transfersPerWriter := 30
	if testing.Short() {
		transfersPerWriter = 8
	}

	var writerWG sync.WaitGroup
	var errMu sync.Mutex
	var writerErrs []error
	for writer := 0; writer < writerCount; writer++ {
		writerWG.Add(1)
		go func(writer int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(int64(writer + 1)))
			for i := 0; i < transfersPerWriter; i++ {
				sourceShard := rng.Intn(2)
				destinationShard := 1 - sourceShard
				sourceAccount := fmt.Sprintf("acct-%d", rng.Intn(accountsPerShard))
				destinationAccount := fmt.Sprintf("acct-%d", rng.Intn(accountsPerShard))
				amount := int64(1 + rng.Intn(5))
				_, err := l.Transfer(ctx, ledger.TransferRequest{
					ID:     fmt.Sprintf("w%d-t%d", writer, i),
					From:   ref(sourceShard, sourceAccount),
					To:     ref(destinationShard, destinationAccount),
					Amount: amount,
				})
				if err != nil {
					errMu.Lock()
					writerErrs = append(writerErrs, err)
					errMu.Unlock()
					return
				}
			}
		}(writer)
	}

	compactionStop := make(chan struct{})
	var compactionWG sync.WaitGroup
	compactionWG.Add(1)
	go func() {
		defer compactionWG.Done()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-compactionStop:
				return
			case <-ticker.C:
				for shard := 0; shard < 2; shard++ {
					db, err := l.Shard(ledger.ShardID(shard))
					if err != nil {
						return
					}
					_ = db.Flush()
					_ = l.CompactShard(ctx, ledger.ShardID(shard))
				}
			}
		}
	}()

	readerStop := make(chan struct{})
	var readerWG sync.WaitGroup
	for reader := 0; reader < 3; reader++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-readerStop:
					return
				case <-ticker.C:
					infos, err := l.ListFreezes(ctx)
					if err != nil {
						continue
					}
					for _, info := range infos {
						view, err := l.OpenFreeze(info.Name)
						if err != nil {
							continue
						}
						_, _ = view.AccountBalances(0)
						_, _ = view.AccountBalances(1)
						_, _ = view.Transfers()
						_ = view.Close()
					}
				}
			}
		}()
	}

	freezeCount := 12
	if testing.Short() {
		freezeCount = 4
	}
	for i := 0; i < freezeCount; i++ {
		name := fmt.Sprintf("concurrent-freeze-%03d", i)
		view, err := l.CreateFreeze(ctx, name)
		require.NoError(t, err)
		requireFreezeConservation(t, view, accountsPerShard, initialBalance)

		// Multiple audit readers use the same immutable view while writers and
		// compaction continue.
		var readWG sync.WaitGroup
		for reader := 0; reader < 4; reader++ {
			readWG.Add(1)
			go func(reader int) {
				defer readWG.Done()
				for j := 0; j < 20; j++ {
					_, _ = view.BalanceAt(0, fmt.Sprintf("acct-%d", (reader+j)%accountsPerShard))
					_, _ = view.BalanceAt(1, fmt.Sprintf("acct-%d", (reader+j+1)%accountsPerShard))
					_, _ = view.Transfers()
				}
			}(reader)
		}
		readWG.Wait()
		require.NoError(t, view.Close())
	}

	writerWG.Wait()
	close(readerStop)
	readerWG.Wait()
	close(compactionStop)
	compactionWG.Wait()

	errMu.Lock()
	require.Empty(t, writerErrs, "writer errors: %v", writerErrs)
	errMu.Unlock()

	requireActiveConservation(t, l, accountsPerShard, initialBalance)

	require.NoError(t, l.Close())
	l2, err := ledger.Open(root, testConfig())
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	infos, err := l2.ListFreezes(ctx)
	require.NoError(t, err)
	require.Len(t, infos, freezeCount)
	for _, info := range infos {
		view, err := l2.OpenFreeze(info.Name)
		require.NoError(t, err)
		requireFreezeConservation(t, view, accountsPerShard, initialBalance)
		require.NoError(t, view.Close())
	}
	requireActiveConservation(t, l2, accountsPerShard, initialBalance)
}

func mustBalance(t *testing.T, l *ledger.Ledger, ref ledger.AccountRef) int64 {
	t.Helper()
	balance, err := l.Balance(context.Background(), ref)
	require.NoError(t, err)
	return balance
}

func mustFrozenBalance(t *testing.T, v *ledger.FreezeView, shard int, account string) int64 {
	t.Helper()
	balance, err := v.BalanceAt(shard, account)
	require.NoError(t, err)
	return balance
}

func requireActiveConservation(t *testing.T, l *ledger.Ledger, accountsPerShard int, initial int64) {
	t.Helper()
	total := int64(0)
	for shard := 0; shard < 2; shard++ {
		for account := 0; account < accountsPerShard; account++ {
			balance, err := l.Balance(context.Background(), ref(shard, fmt.Sprintf("acct-%d", account)))
			require.NoError(t, err)
			total += balance
		}
	}
	require.Equal(t, int64(2)*int64(accountsPerShard)*initial, total)
}
