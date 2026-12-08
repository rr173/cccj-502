package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/cockroachdb/pebble/ledger"
	"github.com/stretchr/testify/require"
)

func TestOrderAuthorizeCaptureReleaseLifecycleAndIdempotency(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	alice := ref(0, "alice")
	bob := ref(1, "bob")
	carol := ref(1, "carol")
	require.NoError(t, l.CreateAccount(ctx, alice, 1000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))
	require.NoError(t, l.CreateAccount(ctx, carol, 0))

	// Authorize reserves 300 without moving book balance.
	order, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-1",
		From:    alice,
		To:      bob,
		Amount:  300,
		Memo:    []byte("shipments"),
	})
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusActive, order.Status)
	require.Equal(t, int64(300), order.Reserved)
	require.Equal(t, int64(0), order.Captured)
	require.Equal(t, int64(300), order.Remaining)
	require.Equal(t, 0, order.PayerShard)
	require.Equal(t, "alice", order.PayerAccount)
	require.Equal(t, 1, order.PayeeShard)
	require.Equal(t, "bob", order.PayeeAccount)

	require.Equal(t, int64(1000), mustBalance(t, l, alice))
	available, err := l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(700), available)
	availableBob, err := l.AvailableBalance(ctx, bob)
	require.NoError(t, err)
	require.Equal(t, int64(0), availableBob)

	// Ordinary withdrawal can only use the unreserved 700.
	withdrawn, err := l.Withdraw(ctx, alice, 700)
	require.NoError(t, err)
	require.Equal(t, int64(300), withdrawn)
	_, err = l.Withdraw(ctx, alice, 1)
	require.ErrorIs(t, err, ledger.ErrInsufficientFunds)
	require.Equal(t, int64(300), mustBalance(t, l, alice))

	_, err = l.Deposit(ctx, alice, 100)
	require.NoError(t, err)
	require.Equal(t, int64(400), mustBalance(t, l, alice))
	available, err = l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(100), available)

	// A second order cannot reserve more than the available balance.
	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-too-big",
		From:    alice,
		To:      carol,
		Amount:  150,
	})
	require.ErrorIs(t, err, ledger.ErrInsufficientFunds)
	_, err = l.OrderStatus(ctx, "order-too-big")
	require.ErrorIs(t, err, ledger.ErrOrderNotFound)

	order2, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-2",
		From:    alice,
		To:      carol,
		Amount:  100,
	})
	require.NoError(t, err)
	require.Equal(t, int64(100), order2.Remaining)
	available, err = l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(0), available)

	// Ordinary cross-shard transfer cannot touch reserved funds.
	_, err = l.Transfer(ctx, ledger.TransferRequest{
		ID: "ordinary-spend", From: alice, To: bob, Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrInsufficientFunds)
	require.Equal(t, int64(400), mustBalance(t, l, alice))
	require.Equal(t, int64(0), mustBalance(t, l, bob))

	// First shipment deduction: 100 of the 300 reserved.
	debit1, err := l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-1", Amount: 100, Memo: []byte("box-1"),
	})
	require.NoError(t, err)
	require.Equal(t, "debit-1", debit1.DebitID)
	require.Equal(t, int64(100), debit1.Amount)
	require.Equal(t, "committed", debit1.State)
	require.Equal(t, int64(300), mustBalance(t, l, alice))
	require.Equal(t, int64(100), mustBalance(t, l, bob))
	order, err = l.OrderStatus(ctx, "order-1")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusActive, order.Status)
	require.Equal(t, int64(100), order.Captured)
	require.Equal(t, int64(200), order.Remaining)
	require.Len(t, order.Debits, 1)
	require.Equal(t, "debit-1", order.Debits[0].DebitID)
	require.Equal(t, int64(100), order.Debits[0].Amount)
	available, err = l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(0), available) // capture moves reserved -> deducted, available unchanged

	// Exact retry of the successful debit returns the original result.
	debit1Retry, err := l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-1", Amount: 100, Memo: []byte("box-1"),
	})
	require.NoError(t, err)
	require.Equal(t, debit1.Sequence, debit1Retry.Sequence)
	require.True(t, debit1Retry.CommittedAt.Equal(debit1.CommittedAt))
	require.Equal(t, int64(300), mustBalance(t, l, alice))
	require.Equal(t, int64(100), mustBalance(t, l, bob))

	// Same debit number with a different amount is rejected.
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-1", Amount: 99,
	})
	require.ErrorIs(t, err, ledger.ErrDebitConflict)
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-1", Amount: 100, Memo: []byte("different-memo"),
	})
	require.ErrorIs(t, err, ledger.ErrDebitConflict)

	// Over-remaining deduction is rejected.
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-too-big", Amount: 201,
	})
	require.ErrorIs(t, err, ledger.ErrInsufficientFunds)

	// Second shipment consumes the rest: order closes as completed.
	debit2, err := l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-2", Amount: 200,
	})
	require.NoError(t, err)
	require.Equal(t, int64(100), mustBalance(t, l, alice))
	require.Equal(t, int64(300), mustBalance(t, l, bob))
	order, err = l.OrderStatus(ctx, "order-1")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusCompleted, order.Status)
	require.Equal(t, int64(300), order.Captured)
	require.Equal(t, int64(0), order.Remaining)
	require.Len(t, order.Debits, 2)

	// Retrying debit-2 after the order closed still returns the original.
	debit2Retry, err := l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-2", Amount: 200,
	})
	require.NoError(t, err)
	require.Equal(t, debit2.Sequence, debit2Retry.Sequence)
	require.Equal(t, int64(100), mustBalance(t, l, alice))
	require.Equal(t, int64(300), mustBalance(t, l, bob))

	// A new debit on a closed order with a fresh number is rejected.
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-1", DebitID: "debit-3", Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrOrderClosed)

	// Same order number with a different authorization is rejected.
	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-1", From: alice, To: bob, Amount: 301,
	})
	require.ErrorIs(t, err, ledger.ErrOrderConflict)
	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-1", From: alice, To: carol, Amount: 300,
	})
	require.ErrorIs(t, err, ledger.ErrOrderConflict)

	// Exact authorization retry returns the original closed order.
	orderRetry, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-1", From: alice, To: bob, Amount: 300, Memo: []byte("shipments"),
	})
	require.NoError(t, err)
	require.Equal(t, order.Sequence, orderRetry.Sequence)
	require.Equal(t, ledger.OrderStatusCompleted, orderRetry.Status)

	// Releasing a fully captured order is a no-op and stays completed.
	released, err := l.Release(ctx, "order-1")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusCompleted, released.Status)
	require.Equal(t, int64(0), released.Remaining)
	require.Equal(t, int64(0), released.Released)
	_, err = l.Release(ctx, "missing-order")
	require.ErrorIs(t, err, ledger.ErrOrderNotFound)

	// Release order-2's untouched 100 reservation: book balance unchanged,
	// reservation freed, order closed as released.
	released2, err := l.Release(ctx, "order-2")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, released2.Status)
	require.Equal(t, int64(100), released2.Reserved)
	require.Equal(t, int64(0), released2.Captured)
	require.Equal(t, int64(0), released2.Remaining)
	require.Equal(t, int64(100), released2.Released)
	require.Equal(t, int64(100), mustBalance(t, l, alice))
	available, err = l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(100), available)

	// Repeated release is idempotent.
	released2Again, err := l.ReleaseOrder(ctx, "order-2")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, released2Again.Status)
	require.Equal(t, int64(0), released2Again.Remaining)
	require.True(t, released2Again.UpdatedAt.Equal(released2.UpdatedAt))

	// The freed remainder is now fully withdrawable; captured funds are not
	// returned (alice only holds the 100 that was never captured).
	_, err = l.Withdraw(ctx, alice, 100)
	require.NoError(t, err)
	require.Equal(t, int64(0), mustBalance(t, l, alice))
	require.Equal(t, int64(300), mustBalance(t, l, bob))
	require.Equal(t, int64(0), mustBalance(t, l, carol))

	orders, err := l.Orders(ctx)
	require.NoError(t, err)
	require.Len(t, orders, 2)
	require.Equal(t, "order-1", orders[0].OrderID)
	require.Equal(t, "order-2", orders[1].OrderID)
}

func TestOrderRequestValidationAndAliases(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)
	require.NoError(t, l.CreateAccount(ctx, ref(0, "a"), 100))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "b"), 0))

	_, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "o", From: ref(0, "a"), To: ref(1, "b"), Amount: 0,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "o", From: ref(0, "a"), To: ref(0, "a"), Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "o/with-slash", From: ref(0, "a"), To: ref(1, "b"), Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	_, err = l.Capture(ctx, ledger.CaptureRequest{OrderID: "o", DebitID: "d", Amount: 0})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)
	_, err = l.Capture(ctx, ledger.CaptureRequest{OrderID: "", DebitID: "d", Amount: 1})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)
	_, err = l.Capture(ctx, ledger.CaptureRequest{OrderID: "o", DebitID: "", Amount: 1})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	// Struct-field aliases and method aliases all work.
	order, err := l.PreAuthorize(ctx, ledger.PreAuthorizeRequest{
		ID:     "alias-order",
		Payer:  ref(0, "a"),
		Payee:  ref(1, "b"),
		Amount: 10,
	})
	require.NoError(t, err)
	require.Equal(t, "alias-order", order.OrderID)

	debit, err := l.Debit(ctx, ledger.DebitRequest{
		OrderID: "alias-order",
		ID:      "alias-debit",
		Amount:  4,
	})
	require.NoError(t, err)
	require.Equal(t, "alias-debit", debit.DebitID)

	got, err := l.GetOrder(ctx, "alias-order")
	require.NoError(t, err)
	require.Equal(t, int64(6), got.Remaining)
	avail, err := l.Available(ctx, ref(0, "a"))
	require.NoError(t, err)
	require.Equal(t, int64(90), avail)

	// Release accepts the request-struct form as well as the ID string, and
	// the naming aliases share their sentinel errors.
	released, err := l.Release(ctx, ledger.ReleaseRequest{OrderID: "alias-order"})
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, released.Status)
	require.Equal(t, int64(6), released.Released)
	avail, err = l.AvailableBalance(ctx, ref(0, "a"))
	require.NoError(t, err)
	require.Equal(t, int64(96), avail)

	_, err = l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "alias-order", Payer: ref(0, "a"), Payee: ref(1, "b"), Amount: 99,
	})
	require.ErrorIs(t, err, ledger.ErrOrderConflict)
	require.ErrorIs(t, err, ledger.ErrOrderIDConflict)
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "alias-order", DebitID: "alias-debit", Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrDebitConflict)
	require.ErrorIs(t, err, ledger.ErrDebitIDConflict)

	// The string form and pointer/struct release targets all compile and
	// remain idempotent.
	again, err := l.ReleaseOrder(ctx, "alias-order")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, again.Status)
	var reqPtr = &ledger.ReleaseRequest{ID: "alias-order"}
	againPtr, err := l.Release(ctx, reqPtr)
	require.NoError(t, err)
	require.Equal(t, again.OrderID, againPtr.OrderID)
}

func TestOrderFreezeViewsCapturePointInTime(t *testing.T) {
	ctx := context.Background()
	l, root := newTestLedger(t)

	alice := ref(0, "alice")
	bob := ref(1, "bob")
	require.NoError(t, l.CreateAccount(ctx, alice, 1000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))

	_, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "order-pit", From: alice, To: bob, Amount: 400,
	})
	require.NoError(t, err)

	// Freeze F1 is taken before any capture.
	f1, err := l.CreateFreeze(ctx, "f-before-capture")
	require.NoError(t, err)
	require.Equal(t, int64(1000), mustFrozenBalance(t, f1, 0, "alice"))
	avail, err := f1.AvailableBalance(alice)
	require.NoError(t, err)
	require.Equal(t, int64(600), avail)
	f1Order, err := f1.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusActive, f1Order.Status)
	require.Equal(t, int64(400), f1Order.Remaining)
	require.Empty(t, f1Order.Debits)

	// Capture 150: book balance and remaining both drop by 150; payee credited.
	_, err = l.Capture(ctx, ledger.CaptureRequest{
		OrderID: "order-pit", DebitID: "d1", Amount: 150,
	})
	require.NoError(t, err)
	require.Equal(t, int64(850), mustBalance(t, l, alice))
	require.Equal(t, int64(150), mustBalance(t, l, bob))

	// Freeze F2 sees the capture fully applied.
	f2, err := l.CreateFreeze(ctx, "f-after-d1")
	require.NoError(t, err)
	require.Equal(t, int64(850), mustFrozenBalance(t, f2, 0, "alice"))
	avail, err = f2.AvailableBalance(alice)
	require.NoError(t, err)
	require.Equal(t, int64(600), avail) // 850 book - 250 remaining
	f2Order, err := f2.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, int64(150), f2Order.Captured)
	require.Equal(t, int64(250), f2Order.Remaining)
	require.Len(t, f2Order.Debits, 1)
	f2Debit, err := f2.DebitRecord("order-pit", "d1")
	require.NoError(t, err)
	require.Equal(t, int64(150), f2Debit.Amount)

	// Release the remaining 250.
	released, err := l.Release(ctx, "order-pit")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, released.Status)
	require.Equal(t, int64(0), released.Remaining)
	require.Equal(t, int64(250), released.Released)
	require.Equal(t, int64(850), mustBalance(t, l, alice))

	// Freeze F3 sees the released order and full available balance.
	f3, err := l.CreateFreeze(ctx, "f-after-release")
	require.NoError(t, err)
	avail, err = f3.AvailableBalance(alice)
	require.NoError(t, err)
	require.Equal(t, int64(850), avail)
	f3Order, err := f3.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusReleased, f3Order.Status)
	require.Equal(t, int64(0), f3Order.Remaining)
	require.Equal(t, int64(250), f3Order.Released)

	// Earlier views are immutable and still report their own time point.
	require.Equal(t, int64(1000), mustFrozenBalance(t, f1, 0, "alice"))
	avail, err = f1.AvailableBalance(alice)
	require.NoError(t, err)
	require.Equal(t, int64(600), avail)
	f1Order, err = f1.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, int64(400), f1Order.Remaining)
	_, err = f1.DebitRecord("order-pit", "d1")
	require.ErrorIs(t, err, ledger.ErrDebitNotFound)
	require.NoError(t, f1.Close())
	require.NoError(t, f2.Close())
	require.NoError(t, f3.Close())

	// Close the active ledger so the same directories can be reopened. The
	// test helper's cleanup calls Close again, which is idempotent.
	require.NoError(t, l.Close())

	// The same point-in-time views reopen after restart through the ledger
	// and through the standalone audit opener.
	l2, err := ledger.Open(root, &ledger.Config{ShardCount: 2})
	require.NoError(t, err)
	defer func() { _ = l2.Close() }()

	reopened, err := l2.OpenFreeze("f-after-d1")
	require.NoError(t, err)
	reopenedOrder, err := reopened.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, int64(250), reopenedOrder.Remaining)
	require.NoError(t, reopened.Close())

	standalone, err := ledger.OpenFreeze(root, "f-before-capture")
	require.NoError(t, err)
	standaloneOrder, err := standalone.OrderStatus("order-pit")
	require.NoError(t, err)
	require.Equal(t, int64(400), standaloneOrder.Remaining)
	standaloneAvail, err := standalone.AvailableBalance(alice)
	require.NoError(t, err)
	require.Equal(t, int64(600), standaloneAvail)
	require.NoError(t, standalone.Close())
}

func TestConcurrentCapturesOnOneOrderNeverExceedReservation(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	alice := ref(0, "alice")
	bob := ref(1, "bob")
	require.NoError(t, l.CreateAccount(ctx, alice, 5000))
	require.NoError(t, l.CreateAccount(ctx, bob, 0))

	_, err := l.Authorize(ctx, ledger.AuthorizeRequest{
		OrderID: "hot-order", From: alice, To: bob, Amount: 1000,
	})
	require.NoError(t, err)
	avail, err := l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(4000), avail)

	const captureCount = 60
	const captureAmount = int64(25) // demand 1500 against a 1000 reservation
	var wg sync.WaitGroup
	var mu sync.Mutex
	var successes int
	var rejected int
	var otherErrs []error

	// Concurrent ordinary withdrawals spend the unreserved 4000 available:
	// 20 * 100 = 2000.
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := l.Withdraw(ctx, alice, 100)
			mu.Lock()
			if err != nil {
				otherErrs = append(otherErrs, err)
			}
			mu.Unlock()
		}()
	}

	for i := 0; i < captureCount; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := l.Capture(ctx, ledger.CaptureRequest{
				OrderID: "hot-order",
				DebitID: fmt.Sprintf("hot-debit-%03d", i),
				Amount:  captureAmount,
			})
			mu.Lock()
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ledger.ErrInsufficientFunds), errors.Is(err, ledger.ErrOrderClosed):
				rejected++
			default:
				otherErrs = append(otherErrs, err)
			}
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	require.Empty(t, otherErrs, "unexpected concurrency errors: %v", otherErrs)
	// Exactly the reservation (1000 / 25 = 40) captures can succeed; the
	// rest are rejected either as insufficient remaining or because the
	// order was auto-closed by the final full capture.
	require.Equal(t, 40, successes)
	require.Equal(t, captureCount-40, rejected)

	order, err := l.OrderStatus(ctx, "hot-order")
	require.NoError(t, err)
	require.Equal(t, ledger.OrderStatusCompleted, order.Status)
	require.Equal(t, int64(1000), order.Reserved)
	require.Equal(t, int64(1000), order.Captured)
	require.Equal(t, int64(0), order.Remaining)
	require.Len(t, order.Debits, 40)

	// Payer book balance: 5000 - 1000 captured - 2000 withdrawn = 2000.
	require.Equal(t, int64(2000), mustBalance(t, l, alice))
	// Payee received exactly the captured total, once per successful debit.
	require.Equal(t, int64(1000), mustBalance(t, l, bob))
	avail, err = l.AvailableBalance(ctx, alice)
	require.NoError(t, err)
	require.Equal(t, int64(2000), avail)

	// Every successful debit is independently idempotent on retry and the
	// total movement is unchanged.
	for _, summary := range order.Debits {
		record, err := l.Capture(ctx, ledger.CaptureRequest{
			OrderID: "hot-order", DebitID: summary.DebitID, Amount: captureAmount,
		})
		require.NoError(t, err)
		require.Equal(t, summary.Sequence, record.Sequence)
	}
	require.Equal(t, int64(2000), mustBalance(t, l, alice))
	require.Equal(t, int64(1000), mustBalance(t, l, bob))
}
