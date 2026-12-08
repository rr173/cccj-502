package ledger_test

import (
	"context"
	"testing"

	"github.com/cockroachdb/pebble/ledger"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

func TestTransferIdempotencyAccountOperationsAndValidation(t *testing.T) {
	ctx := context.Background()
	l, _ := newTestLedger(t)

	require.NoError(t, l.CreateAccount(ctx, ref(0, "alice"), 1000))
	require.NoError(t, l.CreateAccount(ctx, ref(1, "bob"), 0))
	require.ErrorIs(t, l.CreateAccount(ctx, ref(0, "alice"), 1), ledger.ErrAccountExists)

	request := ledger.TransferRequest{
		ID:     "idempotent-transfer",
		From:   ref(0, "alice"),
		To:     ref(1, "bob"),
		Amount: 100,
		Memo:   []byte("same request"),
	}
	first, err := l.Transfer(ctx, request)
	require.NoError(t, err)
	require.Equal(t, int64(900), mustBalance(t, l, ref(0, "alice")))
	require.Equal(t, int64(100), mustBalance(t, l, ref(1, "bob")))

	// Retrying the same durable ID and request returns the original transfer
	// instead of applying the movement twice.
	second, err := l.Transfer(ctx, request)
	require.NoError(t, err)
	require.Equal(t, first.ID, second.ID)
	require.Equal(t, first.Sequence, second.Sequence)
	require.Equal(t, int64(900), mustBalance(t, l, ref(0, "alice")))
	require.Equal(t, int64(100), mustBalance(t, l, ref(1, "bob")))

	// Reusing an ID for a different request is rejected.
	conflicting := request
	conflicting.Amount = 101
	_, err = l.Transfer(ctx, conflicting)
	require.ErrorIs(t, err, ledger.ErrTransferIDConflict)
	require.Equal(t, int64(900), mustBalance(t, l, ref(0, "alice")))

	balance, err := l.Withdraw(ctx, ref(0, "alice"), 250)
	require.NoError(t, err)
	require.Equal(t, int64(650), balance)
	balance, err = l.Deposit(ctx, ref(0, "alice"), 50)
	require.NoError(t, err)
	require.Equal(t, int64(700), balance)

	_, err = l.Withdraw(ctx, ref(0, "alice"), 701)
	require.ErrorIs(t, err, ledger.ErrInsufficientFunds)
	require.Equal(t, int64(700), mustBalance(t, l, ref(0, "alice")))

	_, err = l.Transfer(ctx, ledger.TransferRequest{
		From:   ref(0, "alice"),
		To:     ref(0, "other"),
		Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	_, err = l.Transfer(ctx, ledger.TransferRequest{
		From:   ref(9, "alice"),
		To:     ref(1, "bob"),
		Amount: 1,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)

	_, err = l.Transfer(ctx, ledger.TransferRequest{
		From:   ref(0, "alice"),
		To:     ref(1, "bob"),
		Amount: 0,
	})
	require.ErrorIs(t, err, ledger.ErrInvalidRequest)
}

func TestMemFSFreezeLifecycle(t *testing.T) {
	ctx := context.Background()
	fs := vfs.NewMem()
	root := "/ledger"
	l, err := ledger.Open(root, &ledger.Config{ShardCount: 2, FS: fs})
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	require.NoError(t, l.CreateAccount(ctx, ledger.AccountRef{Shard: 0, Account: "a"}, 10))
	require.NoError(t, l.CreateAccount(ctx, ledger.AccountRef{Shard: 1, Account: "b"}, 0))
	_, err = l.Transfer(ctx, ledger.TransferRequest{
		ID:     "mem-1",
		From:   ledger.AccountRef{Shard: 0, Account: "a"},
		To:     ledger.AccountRef{Shard: 1, Account: "b"},
		Amount: 4,
	})
	require.NoError(t, err)

	view, err := l.CreateFreeze(ctx, "mem-audit")
	require.NoError(t, err)
	require.Equal(t, int64(6), mustFrozenBalance(t, view, 0, "a"))
	require.Equal(t, int64(4), mustFrozenBalance(t, view, 1, "b"))
	require.NoError(t, view.Close())

	reopened, err := ledger.OpenFreeze(root, "mem-audit", fs)
	require.NoError(t, err)
	require.Equal(t, int64(6), mustFrozenBalance(t, reopened, 0, "a"))
	require.NoError(t, reopened.Close())

	require.NoError(t, l.DeleteFreeze("mem-audit"))
	_, err = ledger.OpenFreeze(root, "mem-audit", fs)
	require.ErrorIs(t, err, ledger.ErrFreezeNotFound)
}
