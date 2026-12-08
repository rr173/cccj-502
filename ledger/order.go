package ledger

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
)

// Order lifecycle states.
const (
	// OrderStatusActive means the order still holds a reservation. Its
	// Remaining is positive and may be consumed by captures or released.
	OrderStatusActive = "active"

	// OrderStatusCompleted means the reserved amount was fully captured and
	// the order was closed automatically. Remaining is zero.
	OrderStatusCompleted = "completed"

	// OrderStatusReleased means the caller released the outstanding reservation
	// and the order was closed. Remaining is zero; captured amounts are final.
	OrderStatusReleased = "released"
)

const (
	orderKeyPrefix = "o/"
	debitKeyPrefix = "d/"

	debitRolePayer = "payer"
	debitRolePayee = "payee"

	maxOrderIDLength = 256
)

var (
	// ErrOrderNotFound is returned when an order identifier has no durable
	// order record.
	ErrOrderNotFound = errors.New("ledger: order not found")

	// ErrDebitNotFound is returned when a debit identifier has no complete
	// durable debit group.
	ErrDebitNotFound = errors.New("ledger: debit not found")

	// ErrOrderConflict is returned when an order ID is reused for a
	// pre-authorization request whose endpoints, amount, or memo differ from
	// the original one.
	ErrOrderConflict = errors.New("ledger: order ID reused for a different authorization")

	// ErrDebitConflict is returned when a debit number within an order is
	// reused for a capture request whose amount or memo differs from the
	// original one.
	ErrDebitConflict = errors.New("ledger: debit ID reused for a different debit request")

	// ErrOrderClosed is returned when a capture or other mutating operation is
	// attempted against an order that has already reached a terminal state,
	// except for a retry of the exact same successful request which is
	// idempotent.
	ErrOrderClosed = errors.New("ledger: order is closed")
)

// Compatibility aliases for terminology variants used by callers and audit
// tooling. They share the same underlying sentinel values so errors.Is works
// across naming conventions.
var (
	// ErrOrderIDConflict mirrors the ErrTransferIDConflict naming style.
	ErrOrderIDConflict = ErrOrderConflict
	// ErrDebitIDConflict mirrors the ErrTransferIDConflict naming style.
	ErrDebitIDConflict = ErrDebitConflict
	// ErrOrderAlreadyClosed is an alias for ErrOrderClosed.
	ErrOrderAlreadyClosed = ErrOrderClosed
	// ErrDebitIDNotFound is an alias for ErrDebitNotFound.
	ErrDebitIDNotFound = ErrDebitNotFound
)

// AuthorizeRequest pre-authorizes (reserves) Amount of the payer's available
// balance for one order paid to a payee on a different shard.
//
// The order ID is the idempotency key: repeating the same OrderID with an
// equivalent request returns the original order record, including after the
// order has closed. Reusing the OrderID for a different request returns
// ErrOrderConflict.
type AuthorizeRequest struct {
	// OrderID uniquely identifies the order. When empty a globally unique
	// order ID is generated and returned in the OrderRecord.
	OrderID string

	// ID is an alias for OrderID for callers that prefer the generic name. It
	// is used only when OrderID is empty.
	ID string

	// From is the payer account whose balance is reserved.
	From AccountRef
	// Payer is an alias for From, used when From is the zero value.
	Payer AccountRef

	// To is the payee account. It must reside on a different shard from From.
	To AccountRef
	// Payee is an alias for To, used when To is the zero value.
	Payee AccountRef

	// Amount is the positive reserved amount.
	Amount int64

	// Memo is persisted with the order and available to audit readers.
	Memo []byte
}

// OrderRecord is the durable state of an order and the result returned by
// Authorize, Release, OrderStatus and idempotent capture retries.
type OrderRecord struct {
	OrderID string `json:"order_id"`
	// Sequence is the process-local commit sequence assigned when the order
	// was created. It is stable for the lifetime of the record.
	Sequence uint64 `json:"sequence"`
	Status   string `json:"status"`

	PayerShard   int    `json:"payer_shard"`
	PayerAccount string `json:"payer_account"`
	PayeeShard   int    `json:"payee_shard"`
	PayeeAccount string `json:"payee_account"`

	// Reserved is the originally authorized positive amount.
	Reserved int64 `json:"reserved"`
	// Captured is the sum of all successfully applied debits.
	Captured int64 `json:"captured"`
	// Remaining is the still-reserved amount available for further captures
	// while the order is active. It is zero once the order is closed.
	Remaining int64 `json:"remaining"`
	// Released is the reservation amount returned to the payer when the
	// order was closed by Release. It is zero for active and fully captured
	// (completed) orders. The identity Reserved == Captured + Remaining +
	// Released always holds.
	Released int64 `json:"released,omitempty"`

	Memo      []byte         `json:"memo,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
	Debits    []DebitSummary `json:"debits,omitempty"`
}

// DebitSummary is the per-debit entry embedded in the order record. Every
// entry is written atomically with the payer-side balance and order update,
// so the list always matches the order's Captured total.
type DebitSummary struct {
	DebitID     string    `json:"debit_id"`
	Sequence    uint64    `json:"sequence"`
	Amount      int64     `json:"amount"`
	CommittedAt time.Time `json:"committed_at"`
}

// CaptureRequest deducts Amount from an order's remaining reservation.
//
// DebitID is unique within the order and is the idempotency key. Repeating
// the same (OrderID, DebitID) with an equivalent request returns the original
// DebitRecord even after the order closed. Reusing the debit number for a
// different request returns ErrDebitConflict.
type CaptureRequest struct {
	OrderID string
	// DebitID uniquely identifies this shipment deduction within the order.
	DebitID string
	// ID is an alias for DebitID, used only when DebitID is empty.
	ID string

	Amount int64
	Memo   []byte
}

// DebitRecord is the externally visible result of a successful capture.
type DebitRecord struct {
	OrderID      string    `json:"order_id"`
	DebitID      string    `json:"debit_id"`
	Sequence     uint64    `json:"sequence"`
	PayerShard   int       `json:"payer_shard"`
	PayerAccount string    `json:"payer_account"`
	PayeeShard   int       `json:"payee_shard"`
	PayeeAccount string    `json:"payee_account"`
	Amount       int64     `json:"amount"`
	Memo         []byte    `json:"memo,omitempty"`
	State        string    `json:"state"`
	CommittedAt  time.Time `json:"committed_at"`
}

// ReleaseRequest is the request-struct form of Release.
type ReleaseRequest struct {
	OrderID string
	// ID is an alias for OrderID.
	ID string
}

// DebitLeg is the per-shard durable record written in one Pebble batch
// together with that shard's balance update (and, on the payer shard, the
// order aggregate update). A capture therefore has one payer leg and one
// payee leg, exactly like a transfer.
type DebitLeg struct {
	OrderID      string `json:"order_id"`
	DebitID      string `json:"debit_id"`
	Sequence     uint64 `json:"sequence"`
	Role         string `json:"role"` // debitRolePayer or debitRolePayee
	Shard        int    `json:"shard"`
	Account      string `json:"account"`
	OtherShard   int    `json:"other_shard"`
	OtherAccount string `json:"other_account"`
	Amount       int64  `json:"amount"`
	// Delta is the balance change applied in this shard's commit batch:
	// -Amount for the payer and +Amount for the payee.
	Delta     int64     `json:"delta"`
	Memo      []byte    `json:"memo,omitempty"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
	Reason    string    `json:"reason,omitempty"`
}

type debitGroup struct {
	OrderID string
	DebitID string
}

// Order is an alias for OrderRecord for callers that prefer the shorter name.
type Order = OrderRecord

// Debit is an alias for DebitRecord.
type Debit = DebitRecord

// AuthorizationRequest is an alias for AuthorizeRequest.
type AuthorizationRequest = AuthorizeRequest

// PreAuthorizeRequest is an alias for AuthorizeRequest.
type PreAuthorizeRequest = AuthorizeRequest

// DebitRequest is an alias for CaptureRequest.
type DebitRequest = CaptureRequest

// ChargeRequest is an alias for CaptureRequest.
type ChargeRequest = CaptureRequest

// ReserveRequest is an alias for AuthorizeRequest.
type ReserveRequest = AuthorizeRequest

// OrderAuthorizationRequest and AuthorizeOrderRequest are aliases for
// AuthorizeRequest.
type OrderAuthorizationRequest = AuthorizeRequest
type AuthorizeOrderRequest = AuthorizeRequest

// DeductRequest and CaptureDebitRequest are aliases for CaptureRequest.
type DeductRequest = CaptureRequest
type CaptureDebitRequest = CaptureRequest

// Authorization and OrderAuthorization are aliases for OrderRecord.
type Authorization = OrderRecord
type OrderAuthorization = OrderRecord

// CaptureResult and DebitResult are aliases for DebitRecord.
type CaptureResult = DebitRecord
type DebitResult = DebitRecord

func orderKey(orderID string) []byte {
	return []byte(orderKeyPrefix + orderID)
}

func debitKey(orderID, debitID string) []byte {
	return []byte(debitKeyPrefix + orderID + "/" + debitID)
}

func validateIDSegment(id, what string) error {
	if id == "" {
		return fmt.Errorf("%w: %s is empty", ErrInvalidRequest, what)
	}
	if len(id) > maxOrderIDLength {
		return fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalidRequest, what, maxOrderIDLength)
	}
	// '/' separates order and debit segments in debit keys; NUL is reserved
	// as an internal separator elsewhere. Forbidding both keeps key
	// namespaces unambiguous and prefix scans exact.
	if strings.ContainsAny(id, "/\x00") {
		return fmt.Errorf("%w: %s %q contains a forbidden separator", ErrInvalidRequest, what, id)
	}
	return nil
}

func (req *AuthorizeRequest) normalize() {
	if req.OrderID == "" {
		req.OrderID = req.ID
	}
	if req.From.Account == "" && req.Payer.Account != "" {
		req.From = req.Payer
	}
	if req.To.Account == "" && req.Payee.Account != "" {
		req.To = req.Payee
	}
}

func (req *CaptureRequest) normalize() {
	if req.DebitID == "" {
		req.DebitID = req.ID
	}
}

func validateAuthorizeRequest(req AuthorizeRequest, shardCount int) error {
	if req.Amount <= 0 {
		return fmt.Errorf("%w: authorization amount must be positive", ErrInvalidRequest)
	}
	if err := checkAccountRef(req.From, shardCount); err != nil {
		return fmt.Errorf("payer: %w", err)
	}
	if err := checkAccountRef(req.To, shardCount); err != nil {
		return fmt.Errorf("payee: %w", err)
	}
	if req.From.Shard == req.To.Shard {
		return fmt.Errorf("%w: Authorize requires payer and payee accounts in different shards", ErrInvalidRequest)
	}
	if req.OrderID != "" {
		if err := validateIDSegment(req.OrderID, "order ID"); err != nil {
			return err
		}
	}
	return nil
}

func validateCaptureRequest(req CaptureRequest, shardCount int) error {
	if req.Amount <= 0 {
		return fmt.Errorf("%w: capture amount must be positive", ErrInvalidRequest)
	}
	if err := validateIDSegment(req.OrderID, "order ID"); err != nil {
		return err
	}
	if err := validateIDSegment(req.DebitID, "debit ID"); err != nil {
		return err
	}
	return nil
}

func newOrderID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		panic(fmt.Sprintf("ledger: generate order ID: %v", err))
	}
	return "order-" + hex.EncodeToString(raw[:])
}

func cloneMemo(memo []byte) []byte {
	if len(memo) == 0 {
		return nil
	}
	return append([]byte(nil), memo...)
}

// Authorize reserves Amount of the payer's currently available balance for
// order OrderID. The payer's book balance is unchanged; the reservation is
// recorded in the durable order aggregate and excluded from AvailableBalance
// until captured or released.
func (l *Ledger) Authorize(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	req.normalize()
	if err := validateAuthorizeRequest(req, len(l.shards)); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req.OrderID == "" {
		req.OrderID = newOrderID()
	}

	// The barrier read lock also covers every Capture commit phase, so a
	// freeze checkpoint cannot be taken while an order protocol is mid-flight.
	l.gate.RLock()
	defer l.gate.RUnlock()

	unlockShard := l.leaseShardsRead(int(req.From.Shard))
	defer unlockShard()

	unlock := l.accountLocks.Lock(accountLockKey(int(req.From.Shard), req.From.Account))
	defer unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	payerDB := l.shards[req.From.Shard]
	if existing, err := l.readOrder(payerDB, req.OrderID); err == nil {
		if !authorizationMatches(existing, req) {
			return nil, fmt.Errorf("%w: %s", ErrOrderConflict, req.OrderID)
		}
		return existing, nil
	} else if !isNotFound(err) {
		return nil, err
	}

	balance, err := l.readBalanceLocked(payerDB, req.From.Account)
	if err != nil {
		return nil, err
	}
	reserved, err := l.sumOrderReserved(payerDB, req.From.Account)
	if err != nil {
		return nil, err
	}
	available := balance - reserved
	if available < req.Amount {
		return nil, fmt.Errorf("%w: payer %d/%s available %d (balance %d reserved %d) < authorization %d",
			ErrInsufficientFunds, req.From.Shard, req.From.Account, available, balance, reserved, req.Amount)
	}

	now := time.Now().UTC()
	order := &OrderRecord{
		OrderID:      req.OrderID,
		Sequence:     l.sequence.Add(1),
		Status:       OrderStatusActive,
		PayerShard:   int(req.From.Shard),
		PayerAccount: req.From.Account,
		PayeeShard:   int(req.To.Shard),
		PayeeAccount: req.To.Account,
		Reserved:     req.Amount,
		Captured:     0,
		Remaining:    req.Amount,
		Memo:         cloneMemo(req.Memo),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := l.commitOrder(payerDB, order); err != nil {
		return nil, fmt.Errorf("ledger: commit authorization for order %s: %w", req.OrderID, err)
	}
	return order, nil
}

// Reserve is an alias for Authorize.
func (l *Ledger) Reserve(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	return l.Authorize(ctx, req)
}

// PreAuthorize is an alias for Authorize.
func (l *Ledger) PreAuthorize(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	return l.Authorize(ctx, req)
}

// CreateOrder is an alias for Authorize.
func (l *Ledger) CreateOrder(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	return l.Authorize(ctx, req)
}

// AuthorizeOrder is an alias for Authorize.
func (l *Ledger) AuthorizeOrder(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	return l.Authorize(ctx, req)
}

// PreAuth is a short alias for PreAuthorize/Authorize.
func (l *Ledger) PreAuth(ctx context.Context, req AuthorizeRequest) (*OrderRecord, error) {
	return l.Authorize(ctx, req)
}

func authorizationMatches(order *OrderRecord, req AuthorizeRequest) bool {
	return order.PayerShard == int(req.From.Shard) &&
		order.PayerAccount == req.From.Account &&
		order.PayeeShard == int(req.To.Shard) &&
		order.PayeeAccount == req.To.Account &&
		order.Reserved == req.Amount &&
		bytes.Equal(order.Memo, req.Memo)
}

func (l *Ledger) commitOrder(db *pebble.DB, order *OrderRecord) error {
	data, err := encodeJSON(order)
	if err != nil {
		return err
	}
	return db.Set(orderKey(order.OrderID), data, pebble.Sync)
}

func (l *Ledger) readOrder(db *pebble.DB, orderID string) (*OrderRecord, error) {
	value, err := dbGet(db, orderKey(orderID))
	if err != nil {
		return nil, err
	}
	order, err := decodeJSON[OrderRecord](value)
	if err != nil {
		return nil, err
	}
	if order.OrderID != orderID {
		return nil, fmt.Errorf("ledger: order key %q holds record for %q", orderID, order.OrderID)
	}
	return order, nil
}

// readOrderAnyShard locates an order record on any active shard. Order
// records are always written to the payer's shard.
func (l *Ledger) readOrderAnyShard(orderID string) (*OrderRecord, int, error) {
	key := orderKey(orderID)
	for shard, db := range l.shards {
		value, err := dbGet(db, key)
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, -1, fmt.Errorf("ledger: read order %s from shard %d: %w", orderID, shard, err)
		}
		order, err := decodeJSON[OrderRecord](value)
		if err != nil {
			return nil, -1, err
		}
		if order.OrderID != orderID {
			return nil, -1, fmt.Errorf("ledger: order key %s on shard %d holds record for %s", orderID, shard, order.OrderID)
		}
		return order, shard, nil
	}
	return nil, -1, fmt.Errorf("%w: %s", ErrOrderNotFound, orderID)
}

// sumOrderReserved returns the sum of Remaining over the account's active
// orders. Closed orders always have Remaining zero.
func (l *Ledger) sumOrderReserved(db *pebble.DB, account string) (int64, error) {
	orders, err := scanShardOrders(db)
	if err != nil {
		return 0, err
	}
	var reserved int64
	for _, order := range orders {
		if order.PayerAccount == account && order.Status == OrderStatusActive {
			reserved += order.Remaining
		}
	}
	return reserved, nil
}

func scanShardOrders(db *pebble.DB) ([]*OrderRecord, error) {
	prefix := []byte(orderKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixEnd(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	orders := make([]*OrderRecord, 0)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		order, err := decodeJSON[OrderRecord](iter.Value())
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return orders, nil
}

// AvailableBalance returns the book balance minus the outstanding reservation
// held by the account's active orders. Ordinary withdrawals, transfers and
// other authorizations may only spend this amount.
func (l *Ledger) AvailableBalance(ctx context.Context, ref AccountRef) (int64, error) {
	if err := l.checkOpen(); err != nil {
		return 0, err
	}
	if err := checkAccountRef(ref, len(l.shards)); err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	unlockShard := l.leaseShardsRead(int(ref.Shard))
	defer unlockShard()

	unlock := l.accountLocks.Lock(accountLockKey(int(ref.Shard), ref.Account))
	defer unlock()

	db := l.shards[ref.Shard]
	balance, err := l.readBalanceLocked(db, ref.Account)
	if err != nil {
		return 0, err
	}
	reserved, err := l.sumOrderReserved(db, ref.Account)
	if err != nil {
		return 0, err
	}
	available := balance - reserved
	if available < 0 {
		return 0, fmt.Errorf("ledger: available balance for %d/%s is negative: balance=%d reserved=%d",
			ref.Shard, ref.Account, balance, reserved)
	}
	return available, nil
}

// Available is an alias for AvailableBalance.
func (l *Ledger) Available(ctx context.Context, ref AccountRef) (int64, error) {
	return l.AvailableBalance(ctx, ref)
}

// OrderStatus returns the durable state of an order, including its status,
// reserved/captured/remaining amounts and committed debits.
func (l *Ledger) OrderStatus(ctx context.Context, orderID string) (*OrderRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if orderID == "" {
		return nil, fmt.Errorf("%w: order ID is empty", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	order, _, err := l.readOrderAnyShard(orderID)
	return order, err
}

// GetOrder is an alias for OrderStatus.
func (l *Ledger) GetOrder(ctx context.Context, orderID string) (*OrderRecord, error) {
	return l.OrderStatus(ctx, orderID)
}

// GetOrderStatus is an alias for OrderStatus.
func (l *Ledger) GetOrderStatus(ctx context.Context, orderID string) (*OrderRecord, error) {
	return l.OrderStatus(ctx, orderID)
}

// Order is an alias for OrderStatus.
func (l *Ledger) Order(ctx context.Context, orderID string) (*OrderRecord, error) {
	return l.OrderStatus(ctx, orderID)
}

// Orders returns every durable order across all shards, sorted by order ID.
func (l *Ledger) Orders(ctx context.Context) ([]*OrderRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	orders := make([]*OrderRecord, 0)
	for shard, db := range l.shards {
		found, err := scanShardOrders(db)
		if err != nil {
			return nil, fmt.Errorf("ledger: scan orders on shard %d: %w", shard, err)
		}
		orders = append(orders, found...)
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].OrderID < orders[j].OrderID })
	return orders, nil
}

// Capture applies one shipment deduction against an order's remaining
// reservation. On success the payer's book balance and the order's remaining
// reservation both decrease by Amount and the payee is credited Amount.
func (l *Ledger) Capture(ctx context.Context, req CaptureRequest) (*DebitRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	req.normalize()
	if err := validateCaptureRequest(req, len(l.shards)); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	orderID, debitID := req.OrderID, req.DebitID

	l.gate.RLock()
	defer l.gate.RUnlock()

	// The order's home shard is not known until the locate scan, which reads
	// every shard; take all read leases so a cutover cannot close a handle
	// mid-scan. The cutover lock order is gate-write then shard-write, and
	// this path takes gate-read before shard-read.
	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	// The order aggregate lives on the payer shard; lock both endpoint
	// accounts so the read-decide-commit critical sections are serialized
	// against captures, releases, transfers and withdrawals. keyedLocks
	// acquires the two keys in global order.
	order, _, err := l.readOrderAnyShard(orderID)
	if err != nil {
		return nil, err
	}
	unlockAccounts := l.accountLocks.Lock(
		accountLockKey(order.PayerShard, order.PayerAccount),
		accountLockKey(order.PayeeShard, order.PayeeAccount),
	)
	defer unlockAccounts()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Re-read the order under the account locks; the locate read above only
	// determined the home shard.
	order, err = l.readOrder(l.shards[order.PayerShard], orderID)
	if err != nil {
		return nil, err
	}

	group := debitGroup{OrderID: orderID, DebitID: debitID}

	legs, err := l.readDebitGroup(orderID, debitID, order.PayerShard, order.PayeeShard)
	if err != nil {
		return nil, err
	}
	if len(legs) > 0 {
		if conflict := debitRequestConflict(legs, req); conflict != nil {
			return nil, conflict
		}
		if record, complete := completeDebitGroup(group, legs); complete {
			// Exact successful retry: return the original result even when
			// the order has since closed.
			return record, nil
		}
		// An interrupted attempt (crash, torn WAL, or failed payee commit
		// whose rollback did not complete): repair the committed payer side
		// before re-executing the same request. We already hold both account
		// locks, so use the locked reconciliation path.
		if err := l.reconcileDebitGroupLocked(ctx, group, legs); err != nil {
			return nil, fmt.Errorf("ledger: recover interrupted debit %s/%s: %w", orderID, debitID, err)
		}
		order, err = l.readOrder(l.shards[order.PayerShard], orderID)
		if err != nil {
			return nil, err
		}
	}

	for _, summary := range order.Debits {
		if summary.DebitID == debitID {
			if summary.Amount != req.Amount {
				return nil, fmt.Errorf("%w: order %s debit %s amount %d != %d",
					ErrDebitConflict, orderID, debitID, summary.Amount, req.Amount)
			}
			return nil, fmt.Errorf("ledger: debit %s/%s already recorded but legs are incomplete", orderID, debitID)
		}
	}

	if order.Status != OrderStatusActive {
		return nil, fmt.Errorf("%w: order %s status %s", ErrOrderClosed, orderID, order.Status)
	}
	if req.Amount > order.Remaining {
		return nil, fmt.Errorf("%w: order %s remaining reservation %d < debit %d",
			ErrInsufficientFunds, orderID, order.Remaining, req.Amount)
	}

	payerDB := l.shards[order.PayerShard]
	payeeDB := l.shards[order.PayeeShard]

	payerBalance, err := l.readBalanceLocked(payerDB, order.PayerAccount)
	if err != nil {
		return nil, err
	}
	if payerBalance < req.Amount || payerBalance-req.Amount < 0 {
		return nil, fmt.Errorf("%w: payer %d/%s balance %d < debit %d",
			ErrInsufficientFunds, order.PayerShard, order.PayerAccount, payerBalance, req.Amount)
	}

	payeeBalance, err := l.readBalanceLocked(payeeDB, order.PayeeAccount)
	if err != nil {
		return nil, err
	}
	if payeeBalance > math.MaxInt64-req.Amount {
		return nil, fmt.Errorf("%w: payee %d/%s balance would overflow", ErrInvalidRequest,
			order.PayeeShard, order.PayeeAccount)
	}

	now := time.Now().UTC()
	sequence := l.sequence.Add(1)
	memo := cloneMemo(req.Memo)

	updated := *order
	updated.Captured = order.Captured + req.Amount
	updated.Remaining = order.Remaining - req.Amount
	updated.UpdatedAt = now
	updated.Debits = make([]DebitSummary, 0, len(order.Debits)+1)
	updated.Debits = append(updated.Debits, order.Debits...)
	updated.Debits = append(updated.Debits, DebitSummary{
		DebitID:     debitID,
		Sequence:    sequence,
		Amount:      req.Amount,
		CommittedAt: now,
	})
	if updated.Remaining == 0 {
		updated.Status = OrderStatusCompleted
	} else {
		updated.Status = OrderStatusActive
	}

	payerLeg := &DebitLeg{
		OrderID:      orderID,
		DebitID:      debitID,
		Sequence:     sequence,
		Role:         debitRolePayer,
		Shard:        order.PayerShard,
		Account:      order.PayerAccount,
		OtherShard:   order.PayeeShard,
		OtherAccount: order.PayeeAccount,
		Amount:       req.Amount,
		Delta:        -req.Amount,
		Memo:         memo,
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}
	payeeLeg := &DebitLeg{
		OrderID:      orderID,
		DebitID:      debitID,
		Sequence:     sequence,
		Role:         debitRolePayee,
		Shard:        order.PayeeShard,
		Account:      order.PayeeAccount,
		OtherShard:   order.PayerShard,
		OtherAccount: order.PayerAccount,
		Amount:       req.Amount,
		Delta:        req.Amount,
		Memo:         cloneMemo(req.Memo),
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}

	// Phase 1: the payer batch atomically applies the balance decrement,
	// the order transition and the payer debit leg.
	if err := l.commitPayerCapture(payerDB, payerBalance-req.Amount, &updated, payerLeg); err != nil {
		return nil, fmt.Errorf("ledger: commit payer leg of debit %s/%s: %w", orderID, debitID, err)
	}

	// Phase 2: credit the payee and record the payee leg. If this fails at
	// runtime, synchronously undo phase 1; startup/freeze reconciliation and
	// the targeted repair above cover crashes and failed rollbacks.
	if err := l.commitPayeeCapture(payeeDB, payeeBalance+req.Amount, payeeLeg); err != nil {
		rollbackErr := l.rollbackPayerCapture(order, payerBalance, payerLeg,
			"payee commit failed: "+err.Error())
		if rollbackErr != nil {
			return nil, fmt.Errorf("ledger: commit payee leg of debit %s/%s: %w; payer rollback also failed: %v",
				orderID, debitID, err, rollbackErr)
		}
		return nil, fmt.Errorf("ledger: commit payee leg of debit %s/%s and rolled back payer: %w",
			orderID, debitID, err)
	}

	return debitRecordFromLeg(payerLeg, now), nil
}

// Debit is an alias for Capture.
func (l *Ledger) Debit(ctx context.Context, req CaptureRequest) (*DebitRecord, error) {
	return l.Capture(ctx, req)
}

// Charge is an alias for Capture.
func (l *Ledger) Charge(ctx context.Context, req CaptureRequest) (*DebitRecord, error) {
	return l.Capture(ctx, req)
}

// Deduct is an alias for Capture.
func (l *Ledger) Deduct(ctx context.Context, req CaptureRequest) (*DebitRecord, error) {
	return l.Capture(ctx, req)
}

func debitRecordFromLeg(leg *DebitLeg, committedAt time.Time) *DebitRecord {
	return &DebitRecord{
		OrderID:      leg.OrderID,
		DebitID:      leg.DebitID,
		Sequence:     leg.Sequence,
		PayerShard:   leg.Shard,
		PayerAccount: leg.Account,
		PayeeShard:   leg.OtherShard,
		PayeeAccount: leg.OtherAccount,
		Amount:       leg.Amount,
		Memo:         cloneMemo(leg.Memo),
		State:        transferStateCommitted,
		CommittedAt:  committedAt,
	}
}

func (l *Ledger) commitPayerCapture(db *pebble.DB, newPayerBalance int64, order *OrderRecord, leg *DebitLeg) error {
	batch := db.NewBatch()
	defer batch.Close()

	if err := batch.Set(accountKey(leg.Account), encodeBalance(newPayerBalance), pebble.Sync); err != nil {
		return err
	}
	orderData, err := encodeJSON(order)
	if err != nil {
		return err
	}
	if err := batch.Set(orderKey(order.OrderID), orderData, pebble.Sync); err != nil {
		return err
	}
	legData, err := encodeJSON(leg)
	if err != nil {
		return err
	}
	if err := batch.Set(debitKey(leg.OrderID, leg.DebitID), legData, pebble.Sync); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

func (l *Ledger) commitPayeeCapture(db *pebble.DB, newPayeeBalance int64, leg *DebitLeg) error {
	batch := db.NewBatch()
	defer batch.Close()

	if err := batch.Set(accountKey(leg.Account), encodeBalance(newPayeeBalance), pebble.Sync); err != nil {
		return err
	}
	legData, err := encodeJSON(leg)
	if err != nil {
		return err
	}
	if err := batch.Set(debitKey(leg.OrderID, leg.DebitID), legData, pebble.Sync); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// rollbackPayerCapture reverses a committed payer capture: restores the payer
// balance and the pre-capture order aggregate and marks the payer debit leg
// aborted in one atomic batch. Callers hold the payer account lock.
func (l *Ledger) rollbackPayerCapture(orderBefore *OrderRecord, payerBalanceBefore int64, leg *DebitLeg, reason string) error {
	aborted := *leg
	aborted.State = transferStateAborted
	aborted.Reason = reason
	aborted.UpdatedAt = time.Now().UTC()

	db := l.shards[leg.Shard]
	batch := db.NewBatch()
	defer batch.Close()
	if err := batch.Set(accountKey(leg.Account), encodeBalance(payerBalanceBefore), pebble.Sync); err != nil {
		return err
	}
	orderData, err := encodeJSON(orderBefore)
	if err != nil {
		return err
	}
	if err := batch.Set(orderKey(orderBefore.OrderID), orderData, pebble.Sync); err != nil {
		return err
	}
	legData, err := encodeJSON(&aborted)
	if err != nil {
		return err
	}
	if err := batch.Set(debitKey(leg.OrderID, leg.DebitID), legData, pebble.Sync); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// Release releases the remaining reservation of the identified order and
// closes the order. It never moves money: the payer's book balance is
// untouched and only the order's Remaining is cleared (and Released is set to
// the freed amount). Releasing an already closed order is idempotent and
// returns its terminal record; a fully captured order is already closed as
// completed and Release is a no-op.
//
// target may be the order ID as a string, a ReleaseRequest (or
// *ReleaseRequest), or an OrderRecord/Order carrying the OrderID.
func (l *Ledger) Release(ctx context.Context, target any) (*OrderRecord, error) {
	orderID, err := releaseTargetID(target)
	if err != nil {
		return nil, err
	}
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateIDSegment(orderID, "order ID"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.gate.RLock()
	defer l.gate.RUnlock()

	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	order, _, err := l.readOrderAnyShard(orderID)
	if err != nil {
		return nil, err
	}
	unlock := l.accountLocks.Lock(accountLockKey(order.PayerShard, order.PayerAccount))
	defer unlock()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	order, err = l.readOrder(l.shards[order.PayerShard], orderID)
	if err != nil {
		return nil, err
	}
	if order.Status == OrderStatusActive {
		order.Released = order.Remaining
		order.Remaining = 0
		order.Status = OrderStatusReleased
		order.UpdatedAt = time.Now().UTC()
		if err := l.commitOrder(l.shards[order.PayerShard], order); err != nil {
			return nil, fmt.Errorf("ledger: release order %s: %w", orderID, err)
		}
	}
	return order, nil
}

func releaseTargetID(target any) (string, error) {
	switch v := target.(type) {
	case nil:
		return "", fmt.Errorf("%w: release target is nil", ErrInvalidRequest)
	case string:
		return v, nil
	case ReleaseRequest:
		if v.OrderID != "" {
			return v.OrderID, nil
		}
		return v.ID, nil
	case *ReleaseRequest:
		if v == nil {
			return "", fmt.Errorf("%w: release request is nil", ErrInvalidRequest)
		}
		if v.OrderID != "" {
			return v.OrderID, nil
		}
		return v.ID, nil
	case OrderRecord:
		return v.OrderID, nil
	case *OrderRecord:
		if v == nil {
			return "", fmt.Errorf("%w: order record is nil", ErrInvalidRequest)
		}
		return v.OrderID, nil
	default:
		return "", fmt.Errorf("%w: Release expects an order ID string or ReleaseRequest, got %T",
			ErrInvalidRequest, target)
	}
}

// ReleaseOrder is the string-order-ID form of Release.
func (l *Ledger) ReleaseOrder(ctx context.Context, orderID string) (*OrderRecord, error) {
	return l.Release(ctx, orderID)
}

// ReleaseWithRequest accepts the request-struct form of Release.
func (l *Ledger) ReleaseWithRequest(ctx context.Context, req ReleaseRequest) (*OrderRecord, error) {
	return l.Release(ctx, req)
}

func (l *Ledger) readDebitGroup(orderID, debitID string, shards ...int) (map[int]*DebitLeg, error) {
	legs := make(map[int]*DebitLeg, len(shards))
	for _, shard := range shards {
		value, err := dbGet(l.shards[shard], debitKey(orderID, debitID))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read debit %s/%s from shard %d: %w", orderID, debitID, shard, err)
		}
		leg, err := decodeJSON[DebitLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}
	return legs, nil
}

// debitRequestConflict returns a conflict error if any durable leg records a
// different request for the same debit number.
func debitRequestConflict(legs map[int]*DebitLeg, req CaptureRequest) error {
	for _, leg := range legs {
		if leg == nil {
			continue
		}
		if leg.Amount != req.Amount || !bytes.Equal(leg.Memo, req.Memo) {
			return fmt.Errorf("%w: order %s debit %s has amount %d memo %q, request amount %d memo %q",
				ErrDebitConflict, leg.OrderID, leg.DebitID, leg.Amount, leg.Memo, req.Amount, req.Memo)
		}
	}
	return nil
}

// completeDebitGroup returns the aggregate debit only when both expected
// legs are durable, committed and mutually consistent.
func completeDebitGroup(g debitGroup, legs map[int]*DebitLeg) (*DebitRecord, bool) {
	var payer, payee *DebitLeg
	for shard, leg := range legs {
		if leg == nil || leg.OrderID != g.OrderID || leg.DebitID != g.DebitID ||
			leg.State != transferStateCommitted {
			return nil, false
		}
		if leg.Shard != shard {
			return nil, false
		}
		switch leg.Role {
		case debitRolePayer:
			if payer != nil {
				return nil, false
			}
			payer = leg
		case debitRolePayee:
			if payee != nil {
				return nil, false
			}
			payee = leg
		default:
			return nil, false
		}
	}
	if payer == nil || payee == nil {
		return nil, false
	}
	if payer.Shard == payee.Shard {
		return nil, false
	}
	if payer.Amount <= 0 || payer.Amount != payee.Amount {
		return nil, false
	}
	if payer.Delta != -payer.Amount || payee.Delta != payee.Amount {
		return nil, false
	}
	if payer.OtherShard != payee.Shard || payer.OtherAccount != payee.Account {
		return nil, false
	}
	if payee.OtherShard != payer.Shard || payee.OtherAccount != payer.Account {
		return nil, false
	}
	committedAt := payer.UpdatedAt
	if payee.UpdatedAt.After(committedAt) {
		committedAt = payee.UpdatedAt
	}
	return debitRecordFromLeg(payer, committedAt), true
}

func scanShardDebitLegs(db *pebble.DB) (map[debitGroup]*DebitLeg, error) {
	prefix := []byte(debitKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixEnd(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	legs := make(map[debitGroup]*DebitLeg)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		rest := string(key[len(prefix):]) // "<orderID>/<debitID>"
		orderID, debitID, ok := strings.Cut(rest, "/")
		if !ok || orderID == "" || debitID == "" || strings.Contains(debitID, "/") {
			return nil, fmt.Errorf("ledger: malformed debit key %q", string(key))
		}
		leg, err := decodeJSON[DebitLeg](iter.Value())
		if err != nil {
			return nil, err
		}
		group := debitGroup{OrderID: orderID, DebitID: debitID}
		if existing, ok := legs[group]; ok {
			return nil, fmt.Errorf("ledger: duplicate debit key %q (records shard %d and %d)",
				string(key), existing.Shard, leg.Shard)
		}
		legs[group] = leg
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return legs, nil
}

func (l *Ledger) scanDebitGroups(ctx context.Context) (map[debitGroup]map[int]*DebitLeg, error) {
	groups := make(map[debitGroup]map[int]*DebitLeg)
	for shard, db := range l.shards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		legs, err := scanShardDebitLegs(db)
		if err != nil {
			return nil, fmt.Errorf("ledger: scan debits on shard %d: %w", shard, err)
		}
		for group, leg := range legs {
			groupLegs, ok := groups[group]
			if !ok {
				groupLegs = make(map[int]*DebitLeg)
				groups[group] = groupLegs
			}
			groupLegs[shard] = leg
		}
	}
	return groups, nil
}

// reconcileOrders repairs all interrupted capture groups. A group with two
// consistent committed legs is complete and left alone. Every other group
// has its committed legs reversed atomically (balance and, for the payer
// leg, the order aggregate are restored; the leg is marked aborted), so a
// retry of the same debit number can re-apply the capture exactly once.
func (l *Ledger) reconcileOrders(ctx context.Context) error {
	groups, err := l.scanDebitGroups(ctx)
	if err != nil {
		return err
	}
	ordered := make([]debitGroup, 0, len(groups))
	for group := range groups {
		ordered = append(ordered, group)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].OrderID != ordered[j].OrderID {
			return ordered[i].OrderID < ordered[j].OrderID
		}
		return ordered[i].DebitID < ordered[j].DebitID
	})
	for _, group := range ordered {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, complete := completeDebitGroup(group, groups[group]); complete {
			continue
		}
		if err := l.reconcileDebitGroup(ctx, group, groups[group]); err != nil {
			return fmt.Errorf("ledger: reconcile order debit %s/%s: %w", group.OrderID, group.DebitID, err)
		}
	}
	return nil
}

// reconcileDebitGroup locks the accounts referenced by the group and repairs
// it. It is used by startup/freeze reconciliation where no locks are held.
func (l *Ledger) reconcileDebitGroup(ctx context.Context, group debitGroup, legs map[int]*DebitLeg) error {
	lockKeys := make([]string, 0, len(legs))
	for shard, leg := range legs {
		if leg == nil || leg.OrderID != group.OrderID || leg.DebitID != group.DebitID {
			continue
		}
		if leg.State == transferStateCommitted {
			lockKeys = append(lockKeys, accountLockKey(shard, leg.Account))
		}
	}
	unlock := l.accountLocks.Lock(lockKeys...)
	defer unlock()
	return l.reconcileDebitGroupLocked(ctx, group, legs)
}

// reconcileDebitGroupLocked repairs a group while the endpoint account locks
// are already held (used by Capture's targeted recovery).
func (l *Ledger) reconcileDebitGroupLocked(ctx context.Context, group debitGroup, legs map[int]*DebitLeg) error {
	committed := make([]*DebitLeg, 0, len(legs))
	for shard, leg := range legs {
		if leg == nil || leg.OrderID != group.OrderID || leg.DebitID != group.DebitID {
			continue
		}
		if leg.Shard != shard {
			return fmt.Errorf("ledger: debit %s/%s leg shard mismatch: map key %d record shard %d",
				group.OrderID, group.DebitID, shard, leg.Shard)
		}
		if leg.State == transferStateCommitted {
			committed = append(committed, leg)
		}
	}
	if len(committed) == 0 {
		return nil
	}
	sort.Slice(committed, func(i, j int) bool { return committed[i].Shard < committed[j].Shard })
	for _, leg := range committed {
		if err := ctx.Err(); err != nil {
			return err
		}
		db := l.shards[leg.Shard]
		if err := l.reverseDebitLeg(db, leg, "incomplete cross-shard capture recovery"); err != nil {
			return err
		}
	}
	return nil
}

// reverseDebitLeg applies the inverse of a committed debit leg in one atomic
// batch and marks the leg aborted. For a payer leg it also restores the order
// aggregate so the order's captured/remaining amounts and debit list match
// the state before the interrupted capture. Callers hold the account lock.
func (l *Ledger) reverseDebitLeg(db *pebble.DB, leg *DebitLeg, reason string) error {
	current, err := l.readBalanceLocked(db, leg.Account)
	if err != nil {
		return err
	}
	reversed := current - leg.Delta
	if reversed < 0 {
		return fmt.Errorf("ledger: reverse debit leg %s/%s on %d/%s would produce negative balance %d",
			leg.OrderID, leg.DebitID, leg.Shard, leg.Account, reversed)
	}

	aborted := *leg
	aborted.State = transferStateAborted
	aborted.Reason = reason
	aborted.UpdatedAt = time.Now().UTC()

	batch := db.NewBatch()
	defer batch.Close()
	if err := batch.Set(accountKey(leg.Account), encodeBalance(reversed), pebble.Sync); err != nil {
		return err
	}
	if err := setBatchJSON(batch, debitKey(leg.OrderID, leg.DebitID), &aborted); err != nil {
		return err
	}
	if leg.Role == debitRolePayer {
		order, err := l.readOrder(db, leg.OrderID)
		if err != nil {
			return fmt.Errorf("ledger: read order %s while reversing debit %s: %w", leg.OrderID, leg.DebitID, err)
		}
		order = removeDebitSummary(order, leg.DebitID)
		order.Captured -= leg.Amount
		order.Remaining += leg.Amount
		if order.Status == OrderStatusCompleted && order.Remaining > 0 {
			order.Status = OrderStatusActive
		}
		order.UpdatedAt = aborted.UpdatedAt
		if err := setBatchJSON(batch, orderKey(order.OrderID), order); err != nil {
			return err
		}
	}
	return batch.Commit(pebble.Sync)
}

func removeDebitSummary(order *OrderRecord, debitID string) *OrderRecord {
	kept := order.Debits[:0]
	for _, summary := range order.Debits {
		if summary.DebitID == debitID {
			continue
		}
		kept = append(kept, summary)
	}
	order.Debits = kept
	return order
}

func setBatchJSON(batch *pebble.Batch, key []byte, value any) error {
	data, err := encodeJSON(value)
	if err != nil {
		return err
	}
	return batch.Set(key, data, pebble.Sync)
}

// --- Freeze view support for orders ---

// AvailableBalance returns the available balance captured by the freeze: book
// balance minus the outstanding reservations of the account's active orders
// at the freeze point.
func (v *FreezeView) AvailableBalance(ref AccountRef) (int64, error) {
	if v == nil || v.session == nil {
		return 0, ErrClosed
	}
	if err := checkAccountRef(ref, len(v.session.dbs)); err != nil {
		return 0, err
	}
	db := v.session.dbs[ref.Shard]
	balance, err := dbGet(db, accountKey(ref.Account))
	if isNotFound(err) {
		balance = nil
	} else if err != nil {
		return 0, fmt.Errorf("ledger: read frozen balance %d/%s: %w", ref.Shard, ref.Account, err)
	}
	book := int64(0)
	if balance != nil {
		book, err = decodeBalance(balance)
		if err != nil {
			return 0, err
		}
	}
	orders, err := scanShardOrders(db)
	if err != nil {
		return 0, fmt.Errorf("ledger: scan frozen orders on shard %d: %w", ref.Shard, err)
	}
	var reserved int64
	for _, order := range orders {
		if order.PayerAccount == ref.Account && order.Status == OrderStatusActive {
			reserved += order.Remaining
		}
	}
	return book - reserved, nil
}

// Available is an alias for FreezeView.AvailableBalance.
func (v *FreezeView) Available(ref AccountRef) (int64, error) {
	return v.AvailableBalance(ref)
}

// OrderStatus returns the order state captured by the freeze.
func (v *FreezeView) OrderStatus(orderID string) (*OrderRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	if orderID == "" {
		return nil, fmt.Errorf("%w: order ID is empty", ErrInvalidRequest)
	}
	key := orderKey(orderID)
	for shard, db := range v.session.dbs {
		value, err := dbGet(db, key)
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read frozen order %s from shard %d: %w", orderID, shard, err)
		}
		order, err := decodeJSON[OrderRecord](value)
		if err != nil {
			return nil, err
		}
		return order, nil
	}
	return nil, fmt.Errorf("%w: %s in freeze %q", ErrOrderNotFound, orderID, v.name)
}

// GetOrder is an alias for FreezeView.OrderStatus.
func (v *FreezeView) GetOrder(orderID string) (*OrderRecord, error) {
	return v.OrderStatus(orderID)
}

// GetOrderStatus is an alias for FreezeView.OrderStatus.
func (v *FreezeView) GetOrderStatus(orderID string) (*OrderRecord, error) {
	return v.OrderStatus(orderID)
}

// Order is an alias for FreezeView.OrderStatus.
func (v *FreezeView) Order(orderID string) (*OrderRecord, error) {
	return v.OrderStatus(orderID)
}

// Orders returns every order visible in the freeze, sorted by order ID.
func (v *FreezeView) Orders() ([]*OrderRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	orders := make([]*OrderRecord, 0)
	for shard, db := range v.session.dbs {
		found, err := scanShardOrders(db)
		if err != nil {
			return nil, fmt.Errorf("ledger: scan frozen orders on shard %d: %w", shard, err)
		}
		orders = append(orders, found...)
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].OrderID < orders[j].OrderID })
	return orders, nil
}

// DebitRecord returns a complete debit visible in the freeze. A debit that
// was only partially committed at the barrier is absent (the barrier and
// recovery protocol prevent that for published freezes).
func (v *FreezeView) DebitRecord(orderID, debitID string) (*DebitRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	group := debitGroup{OrderID: orderID, DebitID: debitID}
	legs := make(map[int]*DebitLeg, len(v.session.dbs))
	for shard, db := range v.session.dbs {
		value, err := dbGet(db, debitKey(orderID, debitID))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read frozen debit %s/%s from shard %d: %w", orderID, debitID, shard, err)
		}
		leg, err := decodeJSON[DebitLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}
	record, ok := completeDebitGroup(group, legs)
	if !ok {
		return nil, fmt.Errorf("%w: %s/%s is not complete in freeze %q", ErrDebitNotFound, orderID, debitID, v.name)
	}
	return record, nil
}
