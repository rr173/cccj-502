package ledger

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/cockroachdb/pebble"
)

// ErrTransferIDConflict is returned when a caller reuses a transfer ID for a
// different request.
var ErrTransferIDConflict = errors.New("ledger: transfer ID reused for a different request")

// Transfer executes an atomic cross-shard transfer.
//
// The two shard commits are separate Pebble batches, so the implementation
// uses the durable per-transfer records and startup/freeze reconciliation to
// guarantee that a freeze or audit view never observes a one-sided transfer.
// A successful return means both shard batches were committed and synced.
func (l *Ledger) Transfer(ctx context.Context, req TransferRequest) (*TransferRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if err := validateTransferRequest(req, len(l.shards)); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	id := req.ID
	if id == "" {
		id = newTransferID()
	}
	req.ID = id

	// The barrier read lock covers both leg commits. CreateFreeze takes the
	// corresponding write lock after reconciling pending groups, so a freeze
	// checkpoint cannot be taken while this transfer is only half committed.
	l.gate.RLock()
	defer l.gate.RUnlock()

	// Acquire shard read leases after the barrier lock so the cutover's
	// gate-write then shard-write lock order cannot deadlock.
	unlockShards := l.leaseShardsRead(int(req.From.Shard), int(req.To.Shard))
	defer unlockShards()

	unlockAccounts := l.accountLocks.Lock(
		accountLockKey(int(req.From.Shard), req.From.Account),
		accountLockKey(int(req.To.Shard), req.To.Account),
	)
	defer unlockAccounts()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if existing, err := l.committedTransferForRequest(req); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}

	sequence := l.sequence.Add(1)
	now := time.Now().UTC()
	sourceLeg := &TransferLeg{
		ID:           id,
		Sequence:     sequence,
		Role:         "source",
		Shard:        int(req.From.Shard),
		Account:      req.From.Account,
		OtherShard:   int(req.To.Shard),
		OtherAccount: req.To.Account,
		Amount:       req.Amount,
		Delta:        -req.Amount,
		Memo:         append([]byte(nil), req.Memo...),
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}
	destinationLeg := &TransferLeg{
		ID:           id,
		Sequence:     sequence,
		Role:         "destination",
		Shard:        int(req.To.Shard),
		Account:      req.To.Account,
		OtherShard:   int(req.From.Shard),
		OtherAccount: req.From.Account,
		Amount:       req.Amount,
		Delta:        req.Amount,
		Memo:         append([]byte(nil), req.Memo...),
		State:        transferStateCommitted,
		UpdatedAt:    now,
	}

	sourceDB := l.shards[req.From.Shard]
	destinationDB := l.shards[req.To.Shard]

	sourceBalance, err := l.readBalanceLocked(sourceDB, req.From.Account)
	if err != nil {
		return nil, err
	}
	// Funds reserved by active orders are unavailable to ordinary transfers.
	sourceReserved, err := l.sumOrderReserved(sourceDB, req.From.Account)
	if err != nil {
		return nil, err
	}
	sourceAvailable := sourceBalance - sourceReserved
	if sourceAvailable < req.Amount {
		return nil, fmt.Errorf("%w: source %d/%s available %d (balance %d, reserved %d) < %d",
			ErrInsufficientFunds, req.From.Shard, req.From.Account,
			sourceAvailable, sourceBalance, sourceReserved, req.Amount)
	}
	if sourceBalance-req.Amount < 0 {
		return nil, fmt.Errorf("%w: arithmetic underflow", ErrInvalidRequest)
	}

	if err := l.commitLeg(sourceDB, req.From.Account, sourceBalance-req.Amount, sourceLeg); err != nil {
		return nil, fmt.Errorf("ledger: commit source leg of %s: %w", id, err)
	}

	destinationBalance, err := l.readBalanceLocked(destinationDB, req.To.Account)
	if err != nil {
		// The source leg is durable. Best-effort synchronous rollback keeps
		// the common runtime failure path atomic; reconciliation covers the
		// case where this rollback also fails or the process dies.
		_ = l.rollbackLeg(sourceDB, sourceLeg, "destination balance read failed")
		return nil, err
	}
	if destinationBalance > (1<<63-1)-req.Amount {
		_ = l.rollbackLeg(sourceDB, sourceLeg, "destination balance overflow")
		return nil, fmt.Errorf("%w: destination balance would overflow", ErrInvalidRequest)
	}

	if err := l.commitLeg(destinationDB, req.To.Account, destinationBalance+req.Amount, destinationLeg); err != nil {
		rollbackErr := l.rollbackLeg(sourceDB, sourceLeg, "destination commit failed")
		if rollbackErr != nil {
			return nil, fmt.Errorf("ledger: commit destination leg of %s: %w; source rollback also failed: %v",
				id, err, rollbackErr)
		}
		return nil, fmt.Errorf("ledger: commit destination leg of %s and rolled back source: %w", id, err)
	}

	return &TransferRecord{
		ID:          id,
		Sequence:    sequence,
		FromShard:   int(req.From.Shard),
		FromAccount: req.From.Account,
		ToShard:     int(req.To.Shard),
		ToAccount:   req.To.Account,
		Amount:      req.Amount,
		Memo:        append([]byte(nil), req.Memo...),
		State:       transferStateCommitted,
		CommittedAt: now,
	}, nil
}

// TransferStatus reads all durable legs for id from the active shards.
func (l *Ledger) TransferStatus(ctx context.Context, id string) (*TransferStatus, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: transfer ID is empty", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	legs := make(map[int]*TransferLeg, len(l.shards))
	for shard, db := range l.shards {
		value, err := dbGet(db, transferKey(id))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read transfer %s from shard %d: %w", id, shard, err)
		}
		leg, err := decodeJSON[TransferLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}

	status := &TransferStatus{ID: id, Legs: legs}
	if record, ok := completeTransferGroup(id, legs); ok {
		status.State = transferStateCommitted
		status.Record = record
		return status, nil
	}
	for _, leg := range legs {
		if leg.State == transferStateAborted {
			status.State = transferStateAborted
			return status, nil
		}
	}
	if len(legs) == 0 {
		status.State = "not_found"
		return status, nil
	}
	status.State = "pending_recovery"
	return status, nil
}

func validateTransferRequest(req TransferRequest, shardCount int) error {
	if req.Amount <= 0 {
		return fmt.Errorf("%w: transfer amount must be positive", ErrInvalidRequest)
	}
	if err := checkAccountRef(req.From, shardCount); err != nil {
		return fmt.Errorf("from: %w", err)
	}
	if err := checkAccountRef(req.To, shardCount); err != nil {
		return fmt.Errorf("to: %w", err)
	}
	if req.From.Shard == req.To.Shard {
		return fmt.Errorf("%w: Transfer requires accounts in different shards", ErrInvalidRequest)
	}
	if len(req.ID) > 256 {
		return fmt.Errorf("%w: transfer ID longer than 256 bytes", ErrInvalidRequest)
	}
	return nil
}

func newTransferID() string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		// crypto/rand failure is not recoverable in a usable process.
		panic(fmt.Sprintf("ledger: generate transfer ID: %v", err))
	}
	return "txn-" + hex.EncodeToString(raw[:])
}

func (l *Ledger) commitLeg(db *pebble.DB, account string, balance int64, leg *TransferLeg) error {
	batch := db.NewBatch()
	defer batch.Close()

	if err := batch.Set(accountKey(account), encodeBalance(balance), pebble.Sync); err != nil {
		return err
	}
	data, err := encodeJSON(leg)
	if err != nil {
		return err
	}
	if err := batch.Set(transferKey(leg.ID), data, pebble.Sync); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// rollbackLeg reverses the balance delta represented by a committed leg and
// atomically marks the transfer record aborted. Callers must hold the account
// lock or be running in a quiescent recovery barrier.
func (l *Ledger) rollbackLeg(db *pebble.DB, leg *TransferLeg, reason string) error {
	current, err := l.readBalanceLocked(db, leg.Account)
	if err != nil {
		return err
	}
	// The committed batch applied leg.Delta. Apply its inverse.
	reversed := current - leg.Delta
	if reversed < 0 {
		return fmt.Errorf("ledger: rollback of %d/%s would produce negative balance %d",
			leg.Shard, leg.Account, reversed)
	}
	aborted := *leg
	aborted.State = transferStateAborted
	aborted.Reason = reason
	aborted.UpdatedAt = time.Now().UTC()
	return l.commitLeg(db, leg.Account, reversed, &aborted)
}

func (l *Ledger) committedTransferForRequest(req TransferRequest) (*TransferRecord, error) {
	legs := make(map[int]*TransferLeg, 2)
	for _, ref := range []AccountRef{req.From, req.To} {
		value, err := dbGet(l.shards[ref.Shard], transferKey(req.ID))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read transfer %s: %w", req.ID, err)
		}
		leg, err := decodeJSON[TransferLeg](value)
		if err != nil {
			return nil, err
		}
		legs[int(ref.Shard)] = leg
	}
	record, complete := completeTransferGroup(req.ID, legs)
	if !complete {
		return nil, nil
	}
	if record.FromShard != int(req.From.Shard) || record.FromAccount != req.From.Account ||
		record.ToShard != int(req.To.Shard) || record.ToAccount != req.To.Account ||
		record.Amount != req.Amount || !bytes.Equal(record.Memo, req.Memo) {
		return nil, fmt.Errorf("%w: %s", ErrTransferIDConflict, req.ID)
	}
	return record, nil
}

// completeTransferGroup returns the aggregate record only when both expected
// legs are durable, committed, and mutually consistent.
func completeTransferGroup(id string, legs map[int]*TransferLeg) (*TransferRecord, bool) {
	var source, destination *TransferLeg
	for shard, leg := range legs {
		if leg == nil || leg.ID != id || leg.State != transferStateCommitted {
			return nil, false
		}
		if leg.Shard != shard {
			return nil, false
		}
		switch leg.Role {
		case "source":
			if source != nil {
				return nil, false
			}
			source = leg
		case "destination":
			if destination != nil {
				return nil, false
			}
			destination = leg
		default:
			return nil, false
		}
	}
	if source == nil || destination == nil {
		return nil, false
	}
	if source.Shard == destination.Shard {
		return nil, false
	}
	if source.Amount <= 0 || source.Amount != destination.Amount {
		return nil, false
	}
	if source.Delta != -source.Amount || destination.Delta != destination.Amount {
		return nil, false
	}
	if source.OtherShard != destination.Shard || source.OtherAccount != destination.Account {
		return nil, false
	}
	if destination.OtherShard != source.Shard || destination.OtherAccount != source.Account {
		return nil, false
	}
	committedAt := source.UpdatedAt
	if destination.UpdatedAt.After(committedAt) {
		committedAt = destination.UpdatedAt
	}
	return &TransferRecord{
		ID:          id,
		Sequence:    source.Sequence,
		FromShard:   source.Shard,
		FromAccount: source.Account,
		ToShard:     destination.Shard,
		ToAccount:   destination.Account,
		Amount:      source.Amount,
		Memo:        append([]byte(nil), source.Memo...),
		State:       transferStateCommitted,
		CommittedAt: committedAt,
	}, true
}

func (l *Ledger) scanTransferLegs(ctx context.Context) (map[string]map[int]*TransferLeg, error) {
	groups := make(map[string]map[int]*TransferLeg)
	for shard, db := range l.shards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		legs, err := scanShardTransferLegs(db)
		if err != nil {
			return nil, fmt.Errorf("ledger: scan shard %d transfers: %w", shard, err)
		}
		for id, leg := range legs {
			group, ok := groups[id]
			if !ok {
				group = make(map[int]*TransferLeg)
				groups[id] = group
			}
			group[shard] = leg
		}
	}
	return groups, nil
}

func scanShardTransferLegs(db *pebble.DB) (map[string]*TransferLeg, error) {
	prefix := []byte(transferKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixEnd(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	legs := make(map[string]*TransferLeg)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		id := string(key[len(prefix):])
		leg, err := decodeJSON[TransferLeg](iter.Value())
		if err != nil {
			return nil, err
		}
		legs[id] = leg
	}
	if err := iter.Error(); err != nil {
		return nil, err
	}
	return legs, nil
}

// reconcileTransfers repairs all interrupted cross-shard groups. A group with
// two consistent committed legs is complete and left alone. Every other group
// has its committed legs reversed atomically with an aborted marker, so no
// partial transfer can be observed as a success.
func (l *Ledger) reconcileTransfers(ctx context.Context) error {
	groups, err := l.scanTransferLegs(ctx)
	if err != nil {
		return err
	}
	ids := make([]string, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, complete := completeTransferGroup(id, groups[id]); complete {
			continue
		}
		if err := l.reconcileGroup(ctx, id, groups[id]); err != nil {
			return fmt.Errorf("ledger: reconcile transfer %s: %w", id, err)
		}
	}
	return nil
}

func (l *Ledger) reconcileGroup(ctx context.Context, id string, legs map[int]*TransferLeg) error {
	var committed []*TransferLeg
	lockKeys := make([]string, 0, len(legs))
	for shard, leg := range legs {
		if leg == nil || leg.ID != id {
			continue
		}
		if leg.State == transferStateCommitted {
			committed = append(committed, leg)
			lockKeys = append(lockKeys, accountLockKey(shard, leg.Account))
		}
	}
	if len(committed) == 0 {
		return nil
	}

	unlock := l.accountLocks.Lock(lockKeys...)
	defer unlock()

	// Sort rollback by shard for deterministic behavior.
	sort.Slice(committed, func(i, j int) bool { return committed[i].Shard < committed[j].Shard })
	for _, leg := range committed {
		if err := ctx.Err(); err != nil {
			return err
		}
		db := l.shards[leg.Shard]
		if err := l.rollbackLeg(db, leg, "incomplete cross-shard transfer recovery"); err != nil {
			return err
		}
	}
	return nil
}
