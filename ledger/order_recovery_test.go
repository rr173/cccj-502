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

// orderTornFS wraps the default filesystem and tears the next WAL write for
// one shard whose payload contains all of markers. The partial prefix is
// persisted and the write returns an error, approximating a process abort
// while the last WAL write unit retained only part of its content.
type orderTornFS struct {
	vfs.FS
	shardSubstr string
	markers     []string
}

func (fs *orderTornFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}
	if strings.Contains(name, fs.shardSubstr) && strings.HasSuffix(name, ".log") {
		return &orderTornFile{File: file, markers: fs.markers}, nil
	}
	return file, nil
}

type orderTornFile struct {
	vfs.File
	markers []string
	torn    bool
}

func (f *orderTornFile) Write(p []byte) (int, error) {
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

// TestOrderTornWALRecoveryReversesInterruptedCaptureAndResends verifies the
// partial-shipment failure scenario: a confirmed earlier capture is durable;
// the next capture is unanswered when one shard's last WAL unit is torn;
// after reopen the interrupted capture is fully reversed (order and both
// accounts unaffected by it); resending the original debit then releasing
// the remainder pays that shipment exactly once and never releases captured
// funds.
func TestOrderTornWALRecoveryReversesInterruptedCaptureAndResends(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	fs := &orderTornFS{
		FS:          vfs.Default,
		shardSubstr: "shard-01", // payee bob lives on shard 1
		markers:     []string{"debit-2", `"role":"payee"`},
	}

	l, err := Open(root, &Config{ShardCount: 2, FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	alice := AccountRef{Shard: 0, Account: "alice"}
	bob := AccountRef{Shard: 1, Account: "bob"}
	require.NoError(t, l.CreateAccount(ctx, alice, 1000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))

	_, err = l.Authorize(ctx, AuthorizeRequest{
		OrderID: "order-torn", From: alice, To: bob, Amount: 300,
	})
	require.NoError(t, err)

	// Earlier confirmed shipment: debit-1 = 100.
	d1, err := l.Capture(ctx, CaptureRequest{
		OrderID: "order-torn", DebitID: "debit-1", Amount: 100,
	})
	require.NoError(t, err)
	require.Equal(t, "debit-1", d1.DebitID)
	require.Equal(t, int64(900), mustLedgerBalance(t, l, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l, 1, "bob"))
	order, err := l.OrderStatus(ctx, "order-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusActive, order.Status)
	require.Equal(t, int64(200), order.Remaining)

	// A freeze acknowledged before the WAL damage stays readable afterwards.
	audit, err := l.CreateFreeze(ctx, "order-audit-before-torn")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalanceInternal(t, audit, 0, "alice"))
	frozenOrder, err := audit.OrderStatus("order-torn")
	require.NoError(t, err)
	require.Equal(t, int64(200), frozenOrder.Remaining)
	require.Len(t, frozenOrder.Debits, 1)
	require.NoError(t, audit.Close())

	// The next shipment (debit-2 = 50) is interrupted by the torn payee WAL
	// tail. Pebble treats the WAL write failure as fatal through the ledger
	// logger, which panics so the test can model the aborted process.
	reqD2 := CaptureRequest{OrderID: "order-torn", DebitID: "debit-2", Amount: 50}
	require.Panics(t, func() {
		_, _ = l.Capture(ctx, reqD2)
	})
	_ = l.Close()

	// Reopen with the normal filesystem. Pebble tolerates the partial tail
	// and ledger reconciliation reverses the committed payer leg of D2.
	l2, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	// The confirmed order and debit-1 survive; D2 left no net effect.
	require.Equal(t, int64(900), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l2, 1, "bob"))
	order, err = l2.OrderStatus(ctx, "order-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusActive, order.Status)
	require.Equal(t, int64(300), order.Reserved)
	require.Equal(t, int64(100), order.Captured)
	require.Equal(t, int64(200), order.Remaining)
	require.Len(t, order.Debits, 1)
	require.Equal(t, "debit-1", order.Debits[0].DebitID)

	// The interrupted debit survives only as an aborted payer leg.
	legs, err := l2.readDebitGroup("order-torn", "debit-2", 0, 1)
	require.NoError(t, err)
	require.Len(t, legs, 1)
	require.Equal(t, transferStateAborted, legs[0].State)
	require.Equal(t, debitRolePayer, legs[0].Role)
	require.Equal(t, int64(-50), legs[0].Delta)

	// The 200 still reserved for the pending shipment remains unavailable.
	available, err := l2.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(700), available)

	// The pre-damage freeze still reports the pre-D2 time point.
	view, err := l2.OpenFreeze("order-audit-before-torn")
	require.NoError(t, err)
	require.Equal(t, int64(900), mustFrozenBalanceInternal(t, view, 0, "alice"))
	frozenOrder, err = view.OrderStatus("order-torn")
	require.NoError(t, err)
	require.Equal(t, int64(200), frozenOrder.Remaining)
	require.Len(t, frozenOrder.Debits, 1)
	_, err = view.DebitRecord("order-torn", "debit-2")
	require.ErrorIs(t, err, ErrDebitNotFound)
	require.NoError(t, view.Close())

	// Resend the original D2: reconciliation made the order clean, so the
	// capture applies once with both durable legs.
	d2, err := l2.Capture(ctx, reqD2)
	require.NoError(t, err)
	require.Equal(t, "debit-2", d2.DebitID)
	require.Equal(t, int64(50), d2.Amount)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))
	order, err = l2.OrderStatus(ctx, "order-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusActive, order.Status)
	require.Equal(t, int64(150), order.Captured)
	require.Equal(t, int64(150), order.Remaining)
	require.Len(t, order.Debits, 2)
	available, err = l2.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(700), available) // capture converts reservation into deduction

	// Another resend returns the original result and applies nothing twice.
	d2Again, err := l2.Capture(ctx, reqD2)
	require.NoError(t, err)
	require.Equal(t, d2.Sequence, d2Again.Sequence)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))

	// Release the actual remaining 150. The 150 already captured (100+50)
	// stays with bob and is not released back to alice.
	released, err := l2.Release(ctx, "order-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusReleased, released.Status)
	require.Equal(t, int64(0), released.Remaining)
	require.Equal(t, int64(150), released.Released)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))
	available, err = l2.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(850), available)

	// The released remainder is fully spendable; settling it to bob yields
	// the original 1000 total and confirms D2 was paid exactly once.
	_, err = l2.Transfer(ctx, TransferRequest{
		ID: "final-settlement", From: alice, To: bob, Amount: 850,
	})
	require.NoError(t, err)
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(1000), mustLedgerBalance(t, l2, 1, "bob"))

	groups, err := l2.scanDebitGroups(ctx)
	require.NoError(t, err)
	d2Group := debitGroup{OrderID: "order-torn", DebitID: "debit-2"}
	d2Record, complete := completeDebitGroup(d2Group, groups[d2Group])
	require.True(t, complete)
	require.Equal(t, int64(50), d2Record.Amount)

	// A further restart preserves the final reconciled state.
	require.NoError(t, l2.Close())
	l3, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = l3.Close() }()
	require.Equal(t, int64(0), mustLedgerBalance(t, l3, 0, "alice"))
	require.Equal(t, int64(1000), mustLedgerBalance(t, l3, 1, "bob"))
	order, err = l3.OrderStatus(ctx, "order-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusReleased, order.Status)
	require.Equal(t, int64(150), order.Released)
	groups, err = l3.scanDebitGroups(ctx)
	require.NoError(t, err)
	_, complete = completeDebitGroup(d2Group, groups[d2Group])
	require.True(t, complete)
}

// TestOrderRecoveryCompleteCaptureSurvivesRestart covers the other recovery
// branch: the interrupted capture's two legs were both durable (the process
// aborted before the caller received the answer). Reconciliation keeps the
// complete group; resending the same debit returns the original result
// without a second application.
func TestOrderRecoveryCompleteCaptureSurvivesRestartAndResend(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	l, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	alice := AccountRef{Shard: 0, Account: "alice"}
	bob := AccountRef{Shard: 1, Account: "bob"}
	require.NoError(t, l.CreateAccount(ctx, alice, 1000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))

	_, err = l.Authorize(ctx, AuthorizeRequest{
		OrderID: "order-complete", From: alice, To: bob, Amount: 300,
	})
	require.NoError(t, err)
	_, err = l.Capture(ctx, CaptureRequest{
		OrderID: "order-complete", DebitID: "debit-1", Amount: 100,
	})
	require.NoError(t, err)

	// Construct the state of a D2=50 capture whose payer and payee batches
	// both committed durably but whose response was lost.
	order, err := l.readOrder(l.shards[0], "order-complete")
	require.NoError(t, err)
	now := time.Now().UTC()
	sequence := l.sequence.Add(1)
	reqD2 := CaptureRequest{OrderID: "order-complete", DebitID: "debit-2", Amount: 50}

	updated := *order
	updated.Captured = order.Captured + 50
	updated.Remaining = order.Remaining - 50
	updated.UpdatedAt = now
	updated.Debits = append(append([]DebitSummary{}, order.Debits...), DebitSummary{
		DebitID: "debit-2", Sequence: sequence, Amount: 50, CommittedAt: now,
	})
	payerLeg := &DebitLeg{
		OrderID: "order-complete", DebitID: "debit-2", Sequence: sequence,
		Role: debitRolePayer, Shard: 0, Account: "alice",
		OtherShard: 1, OtherAccount: "bob",
		Amount: 50, Delta: -50, State: transferStateCommitted, UpdatedAt: now,
	}
	payeeLeg := &DebitLeg{
		OrderID: "order-complete", DebitID: "debit-2", Sequence: sequence,
		Role: debitRolePayee, Shard: 1, Account: "bob",
		OtherShard: 0, OtherAccount: "alice",
		Amount: 50, Delta: 50, State: transferStateCommitted, UpdatedAt: now,
	}
	require.NoError(t, l.commitPayerCapture(l.shards[0], 850, &updated, payerLeg))
	require.NoError(t, l.commitPayeeCapture(l.shards[1], 150, payeeLeg))

	// Simulate process abort after durable commit but before acknowledgement.
	require.NoError(t, l.Close())

	l2, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	// The complete capture is kept by recovery.
	recovered, err := l2.OrderStatus(ctx, "order-complete")
	require.NoError(t, err)
	require.Equal(t, OrderStatusActive, recovered.Status)
	require.Equal(t, int64(150), recovered.Captured)
	require.Equal(t, int64(150), recovered.Remaining)
	require.Len(t, recovered.Debits, 2)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))

	// Resending the original debit returns the original record and does not
	// move money a second time.
	resend, err := l2.Capture(ctx, reqD2)
	require.NoError(t, err)
	require.Equal(t, sequence, resend.Sequence)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))

	// Release the remainder and settle; final totals are exactly conserved.
	released, err := l2.Release(ctx, "order-complete")
	require.NoError(t, err)
	require.Equal(t, int64(150), released.Released)
	_, err = l2.Transfer(ctx, TransferRequest{
		ID: "settle-complete", From: alice, To: bob, Amount: 850,
	})
	require.NoError(t, err)
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(1000), mustLedgerBalance(t, l2, 1, "bob"))
}

// TestOrderTornWALRecoveryPayerTail covers the symmetric damage location:
// the interrupted capture's payer batch is the last WAL unit that is only
// partially written on the payer shard. Pebble drops the incomplete tail on
// reopen, so the order and both accounts are untouched by D2; resending the
// original debit then works exactly once.
func TestOrderTornWALRecoveryPayerTail(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "books")
	fs := &orderTornFS{
		FS:          vfs.Default,
		shardSubstr: "shard-00", // payer alice lives on shard 0
		markers:     []string{"debit-2", `"role":"payer"`},
	}

	l, err := Open(root, &Config{ShardCount: 2, FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	alice := AccountRef{Shard: 0, Account: "alice"}
	bob := AccountRef{Shard: 1, Account: "bob"}
	require.NoError(t, l.CreateAccount(ctx, alice, 1000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))
	_, err = l.Authorize(ctx, AuthorizeRequest{
		OrderID: "order-payer-torn", From: alice, To: bob, Amount: 300,
	})
	require.NoError(t, err)
	_, err = l.Capture(ctx, CaptureRequest{
		OrderID: "order-payer-torn", DebitID: "debit-1", Amount: 100,
	})
	require.NoError(t, err)
	require.Equal(t, int64(900), mustLedgerBalance(t, l, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l, 1, "bob"))

	reqD2 := CaptureRequest{OrderID: "order-payer-torn", DebitID: "debit-2", Amount: 50}
	require.Panics(t, func() {
		_, _ = l.Capture(ctx, reqD2)
	})
	_ = l.Close()

	l2, err := Open(root, &Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	// The truncated payer batch never committed: only D1 is present.
	require.Equal(t, int64(900), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(100), mustLedgerBalance(t, l2, 1, "bob"))
	order, err := l2.OrderStatus(ctx, "order-payer-torn")
	require.NoError(t, err)
	require.Equal(t, OrderStatusActive, order.Status)
	require.Equal(t, int64(100), order.Captured)
	require.Equal(t, int64(200), order.Remaining)
	require.Len(t, order.Debits, 1)

	groups, err := l2.scanDebitGroups(ctx)
	require.NoError(t, err)
	g2 := debitGroup{OrderID: "order-payer-torn", DebitID: "debit-2"}
	if legs, ok := groups[g2]; ok {
		for _, leg := range legs {
			require.NotEqual(t, transferStateCommitted, leg.State,
				"torn payer tail must not leave a committed D2 leg")
		}
	}

	// Resend D2, release the real remainder, and settle the full original
	// balance to bob; D2 is paid exactly once.
	d2, err := l2.Capture(ctx, reqD2)
	require.NoError(t, err)
	require.Equal(t, int64(50), d2.Amount)
	require.Equal(t, int64(850), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(150), mustLedgerBalance(t, l2, 1, "bob"))
	released, err := l2.Release(ctx, "order-payer-torn")
	require.NoError(t, err)
	require.Equal(t, int64(150), released.Released)
	_, err = l2.Transfer(ctx, TransferRequest{
		ID: "payer-torn-settle", From: alice, To: bob, Amount: 850,
	})
	require.NoError(t, err)
	require.Equal(t, int64(0), mustLedgerBalance(t, l2, 0, "alice"))
	require.Equal(t, int64(1000), mustLedgerBalance(t, l2, 1, "bob"))

	groups, err = l2.scanDebitGroups(ctx)
	require.NoError(t, err)
	_, complete := completeDebitGroup(g2, groups[g2])
	require.True(t, complete)
}
