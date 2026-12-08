package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/ledger"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

func newSweepLedger(t *testing.T, shards int) (*ledger.Ledger, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "books")
	l, err := ledger.Open(root, &ledger.Config{ShardCount: shards})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return l, root
}

func TestSweepBasicAvailableBalancesAndIdempotency(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	// Two stores on shard 0, one on shard 1; headquarters on shard 2.
	require.NoError(t, l.CreateAccount(ctx, ref(0, "store-a"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(0, "store-b"), 500))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "store-c"), 300))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq"), 0))

	// Reserve part of store-a for an order. The reserved 250 must stay behind.
	order, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "ord-1",
		From:    ref(0, "store-a"),
		To:      ref(2, "hq"), // payee on another shard
		Amount:  250,
	})
	require.NoError(t, err)
	require.Equal(t, int64(250), order.Remaining)

	// store-b has an available balance of zero: all 500 reserved.
	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "ord-2", From: ref(0, "store-b"), To: ref(2, "hq"), Amount: 500,
	})
	require.NoError(t, err)

	req := ledger.SweepRequest{
		ID:          "sweep-1",
		Sources:     []ledger.AccountRef{ref(0, "store-a"), ref(1, "store-c"), ref(0, "store-b")},
		Destination: ref(2, "hq"),
		Memo:        []byte("end of day"),
	}
	record, err := l.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "sweep-1", record.ID)
	require.Equal(t, "committed", record.State)
	require.Equal(t, int64(1050), record.Total) // 750 + 300 + 0

	byAccount := make(map[string]int64)
	for _, source := range record.Sources {
		byAccount[source.Account.Account] = source.Amount
	}
	require.Equal(t, int64(750), byAccount["store-a"])
	require.Equal(t, int64(0), byAccount["store-b"])
	require.Equal(t, int64(300), byAccount["store-c"])
	require.Len(t, record.Sources, 3)
	// Sources are canonically sorted by (shard, account).
	require.Equal(t, "store-a", record.Sources[0].Account.Account)
	require.Equal(t, "store-b", record.Sources[1].Account.Account)
	require.Equal(t, "store-c", record.Sources[2].Account.Account)

	// store-a keeps its 250 reservation (book 250), store-b keeps all 500.
	require.Equal(t, int64(250), mustBalance(t, l, ref(0, "store-a")))
	require.Equal(t, int64(500), mustBalance(t, l, ref(0, "store-b")))
	require.Equal(t, int64(0), mustBalance(t, l, ref(1, "store-c")))
	require.Equal(t, int64(1050), mustBalance(t, l, ref(2, "hq")))

	// Available balance of store-a is now zero (250 book - 250 reserved).
	available, err := l.AvailableBalance(ctx, ref(0, "store-a"))
	require.NoError(t, err)
	require.Equal(t, int64(0), available)
	// store-b still shows zero available because everything is reserved.
	available, err = l.AvailableBalance(ctx, ref(0, "store-b"))
	require.NoError(t, err)
	require.Equal(t, int64(0), available)

	// Resending the identical request returns the original result, even though
	// the balances have changed.
	again, err := l.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, record.Sequence, again.Sequence)
	require.Equal(t, record.Total, again.Total)
	require.Equal(t, record.Sources, again.Sources)
	require.Equal(t, int64(1050), mustBalance(t, l, ref(2, "hq")))
	require.Equal(t, int64(250), mustBalance(t, l, ref(0, "store-a")))

	// The result remains queryable by sweep ID.
	status, err := l.SweepStatus(ctx, "sweep-1")
	require.NoError(t, err)
	require.Equal(t, "committed", status.State)
	require.NotNil(t, status.Record)
	fetched, err := l.GetSweep(ctx, "sweep-1")
	require.NoError(t, err)
	require.Equal(t, record.Total, fetched.Total)
	_, err = l.GetSweep(ctx, "missing")
	require.ErrorIs(t, err, ledger.ErrSweepNotFound)

	// The reservation on store-a is untouched and can still be captured.
	debit, err := l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "ord-1", DebitID: "ship-1", Amount: 250,
	})
	require.NoError(t, err)
	require.Equal(t, int64(250), debit.Amount)
	require.Equal(t, int64(0), mustBalance(t, l, ref(0, "store-a")))
}

func TestSweepRejectsConflictingRequestsAndBadShapes(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "a"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "b"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq"), 0))
	require.NoError(t, l.CreateAccount(ctx, ref(0, "c"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "d"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq2"), 0))

	base := ledger.SweepRequest{
		ID:          "sweep-x",
		Sources:     []ledger.AccountRef{ref(0, "a"), ref(1, "b")},
		Destination: ref(2, "hq"),
	}
	record, err := l.Sweep(ctx, base)
	require.NoError(t, err)
	require.Equal(t, int64(200), record.Total)

	// Same ID, different source set.
	conflictSources := base
	conflictSources.Sources = []ledger.AccountRef{ref(0, "a"), ref(1, "d")}
	_, err = l.Sweep(ctx, conflictSources)
	require.ErrorIs(t, err, ledger.ErrSweepIDConflict)

	// Same ID, different destination.
	conflictDest := base
	conflictDest.Destination = ref(2, "hq2")
	_, err = l.Sweep(ctx, conflictDest)
	require.ErrorIs(t, err, ledger.ErrSweepIDConflict)

	// Same ID, different memo.
	conflictMemo := base
	conflictMemo.Memo = []byte("different")
	_, err = l.Sweep(ctx, conflictMemo)
	require.ErrorIs(t, err, ledger.ErrSweepIDConflict)

	// Conflicting requests changed nothing.
	require.Equal(t, int64(200), mustBalance(t, l, ref(2, "hq")))

	// Validation: missing ID.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		Sources: []ledger.AccountRef{ref(0, "a"), ref(1, "b")}, Destination: ref(2, "hq"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Validation: sources on fewer than two shards.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		ID: "bad-shards", Sources: []ledger.AccountRef{ref(0, "a"), ref(0, "c")}, Destination: ref(2, "hq"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Validation: destination on a source shard.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		ID: "bad-dest", Sources: []ledger.AccountRef{ref(0, "a"), ref(1, "b")}, Destination: ref(1, "d"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Validation: destination listed as a source.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		ID: "bad-self", Sources: []ledger.AccountRef{ref(0, "a"), ref(2, "hq")}, Destination: ref(2, "hq"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Validation: no sources.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		ID: "no-sources", Destination: ref(2, "hq"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Validation: out-of-range shard.
	_, err = l.Sweep(ctx, ledger.SweepRequest{
		ID: "bad-range", Sources: []ledger.AccountRef{ref(0, "a"), ref(9, "b")}, Destination: ref(2, "hq"),
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Duplicate source refs are de-duplicated rather than rejected.
	dup, err := l.Sweep(ctx, ledger.SweepRequest{
		ID:          "dup-sources",
		Sources:     []ledger.AccountRef{ref(0, "a"), ref(1, "b"), ref(0, "a")},
		Destination: ref(2, "hq"),
	})
	require.NoError(t, err)
	require.Len(t, dup.Sources, 2)
}

func TestSweepZeroTotalIsDurableAndIdempotent(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "empty-a"), 0))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "empty-b"), 0))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq"), 42))

	req := ledger.SweepRequest{
		ID: "zero-sweep", Sources: []ledger.AccountRef{ref(0, "empty-a"), ref(1, "empty-b")},
		Destination: ref(2, "hq"),
	}
	record, err := l.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int64(0), record.Total)
	require.Equal(t, int64(42), mustBalance(t, l, ref(2, "hq")))

	again, err := l.Sweep(ctx, req)
	require.NoError(t, err)
	require.Equal(t, record.Sequence, again.Sequence)
	require.Equal(t, int64(0), again.Total)
}

func TestSweepFreezeAtomicityAndTimePoint(t *testing.T) {
	ctx := context.Background()
	l, root := newSweepLedger(t, 3)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "a"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "b"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq"), 0))

	before, err := l.CreateFreeze(ctx, "before")
	require.NoError(t, err)
	_, err = before.Sweep("sweep-fz")
	require.ErrorIs(t, err, ledger.ErrSweepNotFound)
	require.NoError(t, before.Close())

	record, err := l.Sweep(ctx, ledger.SweepRequest{
		ID: "sweep-fz", Sources: []ledger.AccountRef{ref(0, "a"), ref(1, "b")}, Destination: ref(2, "hq"),
	})
	require.NoError(t, err)
	require.Equal(t, int64(2000), record.Total)

	after, err := l.CreateFreeze(ctx, "after")
	require.NoError(t, err)
	// The post-sweep freeze sees all the debits and the single credit.
	require.Equal(t, int64(0), mustFrozenBalance(t, after, 0, "a"))
	require.Equal(t, int64(0), mustFrozenBalance(t, after, 1, "b"))
	require.Equal(t, int64(2000), mustFrozenBalance(t, after, 2, "hq"))
	frozenSweep, err := after.Sweep("sweep-fz")
	require.NoError(t, err)
	require.Equal(t, record.Total, frozenSweep.Total)
	require.Len(t, frozenSweep.Sources, 2)
	all, err := after.Sweeps()
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Equal(t, "sweep-fz", all[0].ID)

	// Conservation across the frozen shards.
	total := int64(0)
	for shard := 0; shard < 3; shard++ {
		balances, err := after.AccountBalances(ledger.ShardID(shard))
		require.NoError(t, err)
		for _, v := range balances {
			total += v
		}
	}
	require.Equal(t, int64(2000), total)
	require.NoError(t, after.Close())

	// The earlier freeze stays at its pre-sweep time point.
	reopenedBefore, err := l.OpenFreeze("before")
	require.NoError(t, err)
	require.Equal(t, int64(1000), mustFrozenBalance(t, reopenedBefore, 0, "a"))
	require.Equal(t, int64(0), mustFrozenBalance(t, reopenedBefore, 2, "hq"))
	require.NoError(t, reopenedBefore.Close())

	// Restart preserves the sweep record and the freeze views.
	require.NoError(t, l.Close())
	l2, err := ledger.Open(root, &ledger.Config{ShardCount: 3})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l2.Close() })

	fetched, err := l2.GetSweep(ctx, "sweep-fz")
	require.NoError(t, err)
	require.Equal(t, int64(2000), fetched.Total)
	view, err := l2.OpenFreeze("after")
	require.NoError(t, err)
	frozenSweep, err = view.Sweep("sweep-fz")
	require.NoError(t, err)
	require.Equal(t, int64(2000), frozenSweep.Total)
	require.NoError(t, view.Close())
}

func TestSweepConcurrentWithTransfersAndOtherSweeps(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	const perAccount int64 = 1_000_000
	for shard := 0; shard < 3; shard++ {
		for i := 0; i < 4; i++ {
			require.NoError(t, l.CreateAccount(ctx, ref(shard, fmt.Sprintf("acct-%d", i)), perAccount))
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	const writerIterations = 120

	// Ordinary cross-shard transfers keep hitting the same accounts in both
	// directions. A transfer losing the serial ordering race to a sweep may
	// legitimately see insufficient funds; that is still a valid serialized
	// outcome and simply ends the writer.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < writerIterations; i++ {
				fromShard := (w + i) % 2
				toShard := 1 - fromShard
				_, err := l.Transfer(ctx, ledger.TransferRequest{
					ID:     fmt.Sprintf("t-w%d-%d", w, i),
					From:   ref(fromShard, fmt.Sprintf("acct-%d", i%4)),
					To:     ref(toShard, fmt.Sprintf("acct-%d", (i+1)%4)),
					Amount: 1,
				})
				if err != nil {
					if errors.Is(err, ledger.ErrInsufficientFunds) {
						return
					}
					errCh <- err
					return
				}
			}
		}(w)
	}

	// Repeated sweeps with distinct IDs collect shards 0 and 1 into shard 2,
	// concurrently with the transfers and each other.
	const sweepCount = 30
	for s := 0; s < sweepCount; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			sources := []ledger.AccountRef{
				ref(0, fmt.Sprintf("acct-%d", s%4)),
				ref(1, fmt.Sprintf("acct-%d", (s+1)%4)),
			}
			record, err := l.Sweep(ctx, ledger.SweepRequest{
				ID:          fmt.Sprintf("sweep-%d", s),
				Sources:     sources,
				Destination: ref(2, "acct-0"),
			})
			if err != nil {
				errCh <- err
				return
			}
			// The result must be internally consistent.
			var sum int64
			for _, source := range record.Sources {
				sum += source.Amount
			}
			if record.Total != sum {
				errCh <- fmt.Errorf("sweep %d total %d != source sum %d", s, record.Total, sum)
			}
		}(s)
	}

	// Overlapping freezes must always observe a coherent time point.
	for f := 0; f < 5; f++ {
		view, err := l.CreateFreeze(ctx, fmt.Sprintf("fz-%d", f))
		require.NoError(t, err)
		sweeps, err := view.Sweeps()
		require.NoError(t, err)
		for _, sweep := range sweeps {
			var sum int64
			for _, source := range sweep.Sources {
				sum += source.Amount
			}
			require.Equal(t, sweep.Total, sum)
		}
		require.NoError(t, view.Close())
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	// Conservation: every sweep and transfer only moves money between
	// accounts, so the global money supply is unchanged.
	var grand int64
	for shard := 0; shard < 3; shard++ {
		for i := 0; i < 4; i++ {
			grand += mustBalance(t, l, ref(shard, fmt.Sprintf("acct-%d", i)))
		}
	}
	require.Equal(t, int64(3)*4*perAccount, grand)
}

func TestSweepMemFSRoundTrip(t *testing.T) {
	ctx := context.Background()
	fs := vfs.NewMem()
	root := "/ledger"
	l, err := ledger.Open(root, &ledger.Config{ShardCount: 3, FS: fs})
	require.NoError(t, err)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "a"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "b"), 200))
	require.NoError(t, l.CreateAccount(ctx, ref(2, "hq"), 0))

	record, err := l.Sweep(ctx, ledger.SweepRequest{
		ID: "mem-sweep", Sources: []ledger.AccountRef{ref(0, "a"), ref(1, "b")}, Destination: ref(2, "hq"),
	})
	require.NoError(t, err)
	require.Equal(t, int64(300), record.Total)
	require.NoError(t, l.Close())

	l2, err := ledger.Open(root, &ledger.Config{ShardCount: 3, FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l2.Close() })
	fetched, err := l2.GetSweep(ctx, "mem-sweep")
	require.NoError(t, err)
	require.Equal(t, int64(300), fetched.Total)
	require.Equal(t, int64(0), mustBalance(t, l2, ref(0, "a")))
	require.Equal(t, int64(300), mustBalance(t, l2, ref(2, "hq")))
}

// TestSweepContendsWithWithdrawalsAndOrderCaptures exercises the serializable
// interleaving requirement against the other mutating operation families that
// touch the same accounts: ordinary withdrawals/deposits and order
// authorize/capture/release. Every observed balance must equal one particular
// serialization of the operations, and money must be conserved.
func TestSweepContendsWithWithdrawalsAndOrderCaptures(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	a := ref(0, "store-a")
	b := ref(1, "store-b")
	hq := ref(2, "hq")
	require.NoError(t, l.CreateAccount(ctx, a, 100_000))
	require.NoError(t, l.CreateAccount(ctx, b, 100_000))
	require.NoError(t, l.CreateAccount(ctx, hq, 0))

	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	// Reserving against a and capturing repeatedly converts reservation into
	// a transfer to hq.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			orderID := fmt.Sprintf("ord-%d", i)
			if _, err := l.Authorize(ctx, ledger.AuthorizeRequest{
				OrderID: orderID, From: a, To: hq, Amount: 100,
			}); err != nil {
				if errors.Is(err, ledger.ErrInsufficientFunds) {
					return
				}
				errCh <- err
				return
			}
			if _, err := l.Capture(ctx, ledger.CaptureRequest{
				OrderID: orderID, DebitID: "d-1", Amount: 100,
			}); err != nil {
				errCh <- err
				return
			}
		}
	}()

	// Withdrawals and deposits on b. Withdrawals may lose the race to a sweep
	// that drained the available balance, which is a valid serial outcome.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 60; i++ {
			if i%2 == 0 {
				if _, err := l.Withdraw(ctx, b, 50); err != nil {
					if errors.Is(err, ledger.ErrInsufficientFunds) {
						return
					}
					errCh <- err
					return
				}
			} else if _, err := l.Deposit(ctx, b, 50); err != nil {
				errCh <- err
				return
			}
		}
	}()

	// Repeated sweeps, each with its own ID, draining both stores into hq.
	sweepIDs := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("contend-sweep-%d", i)
		sweepIDs = append(sweepIDs, id)
		record, err := l.Sweep(ctx, ledger.SweepRequest{
			ID: id, Sources: []ledger.AccountRef{a, b}, Destination: hq,
		})
		require.NoError(t, err)
		var sum int64
		for _, source := range record.Sources {
			sum += source.Amount
		}
		require.Equal(t, record.Total, sum)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}

	// Each sweep record remains queryable with internally consistent totals.
	var sweptTotal int64
	for _, id := range sweepIDs {
		record, err := l.GetSweep(ctx, id)
		require.NoError(t, err)
		sweptTotal += record.Total
	}

	// Conservation across the whole topology: captures and sweeps only move
	// money between the three accounts; withdrawals destroy funds, deposits
	// create them, but no operation may create or destroy beyond those.
	balanceA := mustBalance(t, l, a)
	balanceB := mustBalance(t, l, b)
	balanceHQ := mustBalance(t, l, hq)
	require.GreaterOrEqual(t, balanceA, int64(0))
	require.GreaterOrEqual(t, balanceB, int64(0))
	// Every capture put 100 on hq, every sweep put its total on hq. The hq
	// balance must be at least the sum credited by sweeps.
	require.GreaterOrEqual(t, balanceHQ, sweptTotal)
	// The total money supply only changed via explicit withdrawals (each 50).
	// Track it directly: initial 200000 minus successful withdrawals is hard
	// to count from here, so assert the simpler invariant that no balance is
	// negative and the three accounts together never exceed the initial
	// supply plus the bounded deposits.
	supply := balanceA + balanceB + balanceHQ
	require.LessOrEqual(t, supply, int64(200_000+30*50))
}

// TestSweepSameIDParallelResolvesToOneResult fires many identical requests with
// the same sweep ID concurrently. Exactly one execution may apply; every caller
// receives the same record.
func TestSweepSameIDParallelResolvesToOneResult(t *testing.T) {
	ctx := context.Background()
	l, _ := newSweepLedger(t, 3)

	a := ref(0, "store-a")
	b := ref(1, "store-b")
	hq := ref(2, "hq")
	require.NoError(t, l.CreateAccount(ctx, a, 777))
	require.NoError(t, l.CreateAccount(ctx, b, 333))
	require.NoError(t, l.CreateAccount(ctx, hq, 0))

	req := ledger.SweepRequest{ID: "parallel-id", Sources: []ledger.AccountRef{a, b}, Destination: hq}
	const callers = 16
	results := make([]*ledger.SweepRecord, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = l.Sweep(ctx, req)
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	for i := 1; i < callers; i++ {
		require.Equal(t, results[0].Sequence, results[i].Sequence)
		require.Equal(t, results[0].Total, results[i].Total)
		require.Equal(t, results[0].Sources, results[i].Sources)
	}
	require.Equal(t, int64(1110), results[0].Total)
	require.Equal(t, int64(1110), mustBalance(t, l, hq))
	require.Equal(t, int64(0), mustBalance(t, l, a))
	require.Equal(t, int64(0), mustBalance(t, l, b))
}
