package ledger

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/stretchr/testify/require"
)

// checkSnapshotOrderInvariants checks order arithmetic and the all-or-nothing
// debit-group property for one consistent snapshot (active ledger or freeze
// checkpoint). It returns a joined problem list instead of failing the test
// directly so callers can run it while background writers are still active.
func checkSnapshotOrderInvariants(orders []*OrderRecord, groups map[debitGroup]map[int]*DebitLeg) error {
	var problems []string
	add := func(format string, args ...any) {
		problems = append(problems, fmt.Sprintf(format, args...))
	}
	for _, order := range orders {
		if order.Reserved != order.Captured+order.Remaining+order.Released {
			add("order %s arithmetic: reserved=%d captured=%d remaining=%d released=%d",
				order.OrderID, order.Reserved, order.Captured, order.Remaining, order.Released)
		}
		switch order.Status {
		case OrderStatusActive:
			if order.Remaining <= 0 {
				add("active order %s has non-positive remaining %d", order.OrderID, order.Remaining)
			}
			if order.Released != 0 {
				add("active order %s has released amount %d", order.OrderID, order.Released)
			}
		case OrderStatusCompleted:
			if order.Remaining != 0 || order.Released != 0 {
				add("completed order %s has remaining=%d released=%d",
					order.OrderID, order.Remaining, order.Released)
			}
			if order.Reserved != order.Captured {
				add("completed order %s reserved %d != captured %d",
					order.OrderID, order.Reserved, order.Captured)
			}
		case OrderStatusReleased:
			if order.Remaining != 0 {
				add("released order %s has remaining %d", order.OrderID, order.Remaining)
			}
			if order.Released != order.Reserved-order.Captured {
				add("released order %s released=%d but reserved-captured=%d",
					order.OrderID, order.Released, order.Reserved-order.Captured)
			}
		default:
			add("order %s has unknown status %q", order.OrderID, order.Status)
		}

		var capturedFromLegs int64
		for _, summary := range order.Debits {
			group := debitGroup{OrderID: order.OrderID, DebitID: summary.DebitID}
			record, complete := completeDebitGroup(group, groups[group])
			if !complete {
				add("order %s debit %s is not complete in snapshot", order.OrderID, summary.DebitID)
				continue
			}
			if record.Amount != summary.Amount {
				add("order %s debit %s amount summary=%d leg=%d",
					order.OrderID, summary.DebitID, summary.Amount, record.Amount)
			}
			if record.PayerShard != order.PayerShard || record.PayerAccount != order.PayerAccount ||
				record.PayeeShard != order.PayeeShard || record.PayeeAccount != order.PayeeAccount {
				add("order %s debit %s endpoints do not match order", order.OrderID, summary.DebitID)
			}
			capturedFromLegs += summary.Amount
		}
		if order.Captured != capturedFromLegs {
			add("order %s captured %d does not match debit list total %d",
				order.OrderID, order.Captured, capturedFromLegs)
		}
	}

	// Every debit group containing a committed leg must be a complete
	// two-leg group. Aborted-only groups are repaired remnants.
	for group, legs := range groups {
		hasCommitted := false
		for _, leg := range legs {
			if leg != nil && leg.State == transferStateCommitted {
				hasCommitted = true
			}
		}
		if hasCommitted {
			if _, complete := completeDebitGroup(group, legs); !complete {
				add("snapshot contains partial debit group %s/%s: %#v", group.OrderID, group.DebitID, legs)
			}
		}
	}
	if len(problems) == 0 {
		return nil
	}
	return errors.New(stringsJoin(problems))
}

// stringsJoin joins problems with newlines without importing strings just
// for this test helper.
func stringsJoin(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += "\n"
		}
		out += p
	}
	return out
}

func snapshotDebitGroups(dbs []*pebble.DB) (map[debitGroup]map[int]*DebitLeg, error) {
	groups := make(map[debitGroup]map[int]*DebitLeg)
	for shard, db := range dbs {
		legs, err := scanShardDebitLegs(db)
		if err != nil {
			return nil, fmt.Errorf("scan shard %d debits: %w", shard, err)
		}
		for group, leg := range legs {
			if groups[group] == nil {
				groups[group] = make(map[int]*DebitLeg)
			}
			groups[group][shard] = leg
		}
	}
	return groups, nil
}

func sumBalancesErr(balance func(AccountRef) (int64, error), refs []AccountRef) (int64, error) {
	var total int64
	for _, ref := range refs {
		b, err := balance(ref)
		if err != nil {
			return 0, err
		}
		total += b
	}
	return total, nil
}

// TestConcurrentOrdersCapturesReleasesSpendAndFreezes runs mixed order
// operations, ordinary cross-shard transfers and background compaction while
// named freeze views are created at different times. Each freeze is checked
// for conservation and the all-or-nothing debit property; the same views are
// re-verified after a full restart.
func TestConcurrentOrdersCapturesReleasesSpendAndFreezes(t *testing.T) {
	if testing.Short() {
		t.Skip("stress test skipped in -short mode")
	}
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")

	openLedger := func() *Ledger {
		l, err := Open(root, &Config{
			ShardCount: 2,
			NewDBOptions: func(shard int) *pebble.Options {
				return &pebble.Options{MemTableSize: 256 << 10}
			},
		})
		require.NoError(t, err)
		return l
	}
	l := openLedger()
	t.Cleanup(func() { _ = l.Close() })

	// Four funded payer accounts (two per shard) and four zero-balance
	// payee accounts (two per shard). Every operation in this test conserves
	// total value: captures and transfers move funds; authorize/release move
	// nothing.
	const fundedPerAccount int64 = 100_000_000
	var allRefs []AccountRef
	var payerRefs []AccountRef
	var payeeRefs []AccountRef
	for shard := 0; shard < 2; shard++ {
		for i := 0; i < 2; i++ {
			payer := AccountRef{Shard: ShardID(shard), Account: fmt.Sprintf("payer-%d", i)}
			require.NoError(t, l.CreateAccount(ctx, payer, fundedPerAccount))
			payerRefs = append(payerRefs, payer)
			allRefs = append(allRefs, payer)
			payee := AccountRef{Shard: ShardID(shard), Account: fmt.Sprintf("payee-%d", i)}
			require.NoError(t, l.CreateAccount(ctx, payee, 0))
			payeeRefs = append(payeeRefs, payee)
			allRefs = append(allRefs, payee)
		}
	}
	const initialTotal = int64(4) * fundedPerAccount
	total, err := sumBalancesErr(func(r AccountRef) (int64, error) { return l.Balance(ctx, r) }, allRefs)
	require.NoError(t, err)
	require.Equal(t, initialTotal, total)

	// Pre-create a pool of orders spread across both shard directions.
	const orderCount = 16
	orderIDs := make([]string, orderCount)
	for i := 0; i < orderCount; i++ {
		payerShard := i % 2
		payer := payerRefs[payerShard*2+(i/2)%2]
		payeeShard := 1 - payerShard
		payee := payeeRefs[payeeShard*2+i%2]
		reserved := int64(1_000_000 + i*100_000)
		id := fmt.Sprintf("order-%03d", i)
		_, err := l.Authorize(ctx, AuthorizeRequest{
			OrderID: id, From: payer, To: payee, Amount: reserved,
			Memo: []byte(fmt.Sprintf("order-memo-%d", i)),
		})
		require.NoError(t, err)
		orderIDs[i] = id
	}

	var writerWG sync.WaitGroup
	var errMu sync.Mutex
	var writerErrs []error
	addErr := func(err error) {
		errMu.Lock()
		writerErrs = append(writerErrs, err)
		errMu.Unlock()
	}
	acceptable := func(err error) bool {
		return errors.Is(err, ErrInsufficientFunds) || errors.Is(err, ErrOrderClosed)
	}

	// Background flush + compaction on both shards for the whole run.
	compactionStop := make(chan struct{})
	var compactionWG sync.WaitGroup
	compactionWG.Add(1)
	go func() {
		defer compactionWG.Done()
		ticker := time.NewTicker(3 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-compactionStop:
				return
			case <-ticker.C:
				for shard := 0; shard < 2; shard++ {
					if db, err := l.Shard(ShardID(shard)); err == nil {
						_ = db.Flush()
					}
					_ = l.CompactShard(ctx, ShardID(shard))
				}
			}
		}
	}()

	// Mixed writers: captures (unique debit numbers), releases and ordinary
	// cross-shard transfers, plus query calls.
	const writerCount = 6
	const iterations = 60
	for writer := 0; writer < writerCount; writer++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(int64(w + 101)))
			for i := 0; i < iterations; i++ {
				op := rng.Intn(10)
				switch {
				case op < 5: // capture
					orderID := orderIDs[rng.Intn(orderCount)]
					amount := int64(1 + rng.Intn(500_000))
					_, err := l.Capture(ctx, CaptureRequest{
						OrderID: orderID,
						DebitID: fmt.Sprintf("d-w%d-i%d", w, i),
						Amount:  amount,
					})
					if err != nil && !acceptable(err) {
						addErr(fmt.Errorf("writer %d capture %s: %w", w, orderID, err))
						return
					}
				case op < 7: // release
					orderID := orderIDs[rng.Intn(orderCount)]
					if _, err := l.Release(ctx, orderID); err != nil {
						addErr(fmt.Errorf("writer %d release %s: %w", w, orderID, err))
						return
					}
				case op < 9: // ordinary cross-shard transfer
					source := payerRefs[rng.Intn(len(payerRefs))]
					destShard := 1 - int(source.Shard)
					dest := allRefs[destShard*4+rng.Intn(4)]
					amount := int64(1 + rng.Intn(1000))
					_, err := l.Transfer(ctx, TransferRequest{
						ID:     fmt.Sprintf("tx-w%d-i%d", w, i),
						From:   source,
						To:     dest,
						Amount: amount,
					})
					if err != nil && !errors.Is(err, ErrInsufficientFunds) {
						addErr(fmt.Errorf("writer %d transfer: %w", w, err))
						return
					}
				default: // queries
					if _, err := l.OrderStatus(ctx, orderIDs[rng.Intn(orderCount)]); err != nil {
						addErr(err)
						return
					}
					ref := allRefs[rng.Intn(len(allRefs))]
					if _, err := l.AvailableBalance(ctx, ref); err != nil {
						addErr(err)
						return
					}
				}
			}
		}(writer)
	}

	// Create and verify time-point freeze views while writers and compaction
	// are active. Verification problems are collected; the test fails after
	// all background goroutines have quiesced.
	const freezeCount = 10
	freezeNames := make([]string, 0, freezeCount)
	var freezeProblems []string
	for i := 0; i < freezeCount; i++ {
		name := fmt.Sprintf("stress-freeze-%03d", i)
		view, err := l.CreateFreeze(ctx, name)
		if err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("create %s: %v", name, err))
			continue
		}

		frozenOrders, err := view.Orders()
		if err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("%s orders: %v", name, err))
			_ = view.Close()
			continue
		}
		frozenGroups, err := snapshotDebitGroups(view.session.dbs)
		if err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("%s groups: %v", name, err))
			_ = view.Close()
			continue
		}
		if err := checkSnapshotOrderInvariants(frozenOrders, frozenGroups); err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("freeze %s:\n%v", name, err))
		}

		if total, err := sumBalancesErr(func(r AccountRef) (int64, error) { return view.Balance(r) }, allRefs); err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("%s balance sum: %v", name, err))
		} else if total != initialTotal {
			freezeProblems = append(freezeProblems, fmt.Sprintf("freeze %s conservation: got %d want %d", name, total, initialTotal))
		}

		for _, ref := range allRefs {
			book, err := view.Balance(ref)
			if err != nil {
				freezeProblems = append(freezeProblems, fmt.Sprintf("%s balance %v: %v", name, ref, err))
				continue
			}
			available, err := view.AvailableBalance(ref)
			if err != nil {
				freezeProblems = append(freezeProblems, fmt.Sprintf("%s available %v: %v", name, ref, err))
				continue
			}
			var reserved int64
			for _, order := range frozenOrders {
				if order.PayerShard == int(ref.Shard) && order.PayerAccount == ref.Account &&
					order.Status == OrderStatusActive {
					reserved += order.Remaining
				}
			}
			if book-reserved != available {
				freezeProblems = append(freezeProblems,
					fmt.Sprintf("freeze %s available mismatch for %v: book=%d reserved=%d available=%d",
						name, ref, book, reserved, available))
			}
		}

		if err := view.Close(); err != nil {
			freezeProblems = append(freezeProblems, fmt.Sprintf("close %s: %v", name, err))
		}
		freezeNames = append(freezeNames, name)
		time.Sleep(15 * time.Millisecond)
	}

	writerWG.Wait()
	close(compactionStop)
	compactionWG.Wait()

	errMu.Lock()
	require.Empty(t, writerErrs, "writer errors: %v", writerErrs)
	errMu.Unlock()
	require.Empty(t, freezeProblems, "freeze invariant problems:\n%s", stringsJoin(freezeProblems))

	// Quiescent active-ledger invariants.
	require.NoError(t, l.reconcileOrders(ctx))
	activeOrders, err := l.Orders(ctx)
	require.NoError(t, err)
	activeGroups, err := l.scanDebitGroups(ctx)
	require.NoError(t, err)
	require.NoError(t, checkSnapshotOrderInvariants(activeOrders, activeGroups))
	total, err = sumBalancesErr(func(r AccountRef) (int64, error) { return l.Balance(ctx, r) }, allRefs)
	require.NoError(t, err)
	require.Equal(t, initialTotal, total, "active conservation")
	for _, ref := range allRefs {
		book, err := l.Balance(ctx, ref)
		require.NoError(t, err)
		available, err := l.AvailableBalance(ctx, ref)
		require.NoError(t, err)
		var reserved int64
		for _, order := range activeOrders {
			if order.PayerShard == int(ref.Shard) && order.PayerAccount == ref.Account &&
				order.Status == OrderStatusActive {
				reserved += order.Remaining
			}
		}
		require.Equal(t, book-reserved, available)
	}

	// Every freeze created during the run reopens from the live ledger and
	// still satisfies the same invariants at its own time point.
	for _, name := range freezeNames {
		view, err := l.OpenFreeze(name)
		require.NoError(t, err)
		orders, err := view.Orders()
		require.NoError(t, err)
		groups, err := snapshotDebitGroups(view.session.dbs)
		require.NoError(t, err)
		require.NoError(t, checkSnapshotOrderInvariants(orders, groups))
		total, err := sumBalancesErr(func(r AccountRef) (int64, error) { return view.Balance(r) }, allRefs)
		require.NoError(t, err)
		require.Equal(t, initialTotal, total, "reopened freeze %s conservation", name)
		require.NoError(t, view.Close())
	}

	// Restart the active ledger and re-verify everything, including the
	// durable freeze checkpoints through the reopened ledger.
	require.NoError(t, l.Close())
	l = openLedger()

	restartedOrders, err := l.Orders(ctx)
	require.NoError(t, err)
	restartedGroups, err := l.scanDebitGroups(ctx)
	require.NoError(t, err)
	require.NoError(t, checkSnapshotOrderInvariants(restartedOrders, restartedGroups))
	total, err = sumBalancesErr(func(r AccountRef) (int64, error) { return l.Balance(ctx, r) }, allRefs)
	require.NoError(t, err)
	require.Equal(t, initialTotal, total, "restarted active conservation")

	for _, name := range freezeNames {
		view, err := l.OpenFreeze(name)
		require.NoError(t, err)
		orders, err := view.Orders()
		require.NoError(t, err)
		groups, err := snapshotDebitGroups(view.session.dbs)
		require.NoError(t, err)
		require.NoError(t, checkSnapshotOrderInvariants(orders, groups))
		require.NoError(t, view.Close())
	}
}
