package ledger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
)

// Sweep protocol state and key layout.
//
// A sweep ("归集") moves the available balances of several store accounts that
// live on at least two different shards into one headquarters account on yet
// another shard in a single all-or-nothing operation.
//
// Like a cross-shard transfer, a sweep cannot be one Pebble transaction across
// shards. Instead every participating shard commits one atomic batch holding
// the balance changes of every sweep account on that shard plus one durable
// sweep leg keyed by the sweep ID:
//
//	g/<sweepID> -> SweepLeg
//
// The set of legs, one per participating shard, is the recovery group. A group
// whose legs are all durable, committed and mutually consistent is a complete
// sweep and is visible as one SweepRecord. Every other group (the process died
// after some shard batches committed, or a shard WAL retained only a partial
// tail) has every committed leg reversed atomically with an aborted marker, so
// the interrupted sweep leaves no debit and no credit behind and the same
// request can be resent to apply exactly once.
const sweepKeyPrefix = "g/"

var (
	// ErrSweepNotFound is returned when a sweep identifier has no complete
	// durable sweep group in a freeze or the active ledger.
	ErrSweepNotFound = errors.New("ledger: sweep not found")

	// ErrSweepIDConflict is returned when a sweep ID is reused for a request
	// whose source account set or destination account differs from the
	// original one.
	ErrSweepIDConflict = errors.New("ledger: sweep ID reused for a different request")
)

// Compatibility aliases matching the transfer/order terminology.
var (
	// ErrCollectionNotFound is an alias for ErrSweepNotFound.
	ErrCollectionNotFound = ErrSweepNotFound
	// ErrSweepConflict is an alias for ErrSweepIDConflict.
	ErrSweepConflict = ErrSweepIDConflict
	// ErrCollectionIDConflict is an alias for ErrSweepIDConflict.
	ErrCollectionIDConflict = ErrSweepIDConflict
)

// SweepRequest describes one end-of-day balance collection. The caller supplies
// a unique sweep ID, a set of source accounts spread over at least two shards,
// and a destination account on a shard distinct from every source shard.
type SweepRequest struct {
	// ID uniquely identifies the sweep and is the idempotency key. It is
	// required because the operation is explicitly named by the caller.
	ID string

	// Sources are the store accounts whose available balances are swept.
	// They must span at least two shards and must not include the
	// destination account.
	Sources []AccountRef

	// Destination is the headquarters account receiving the total. It must
	// reside on a shard that contains no source account.
	Destination AccountRef

	// Memo is persisted with every sweep leg and is available to audit
	// readers. It is not interpreted by the ledger.
	Memo []byte
}

// CollectionRequest is an alias for SweepRequest.
type CollectionRequest = SweepRequest

// SweepSource reports how much one source account actually transferred.
type SweepSource struct {
	Account AccountRef `json:"account"`
	// Amount is the available balance that was debited from the account. It
	// may be zero when the account had no spendable balance at sweep time.
	Amount int64 `json:"amount"`
}

// SweepRecord is the externally visible, fully applied sweep. It is stored
// durably in the sweep legs and returned unchanged by idempotent retries even
// when the participating balances have since changed.
type SweepRecord struct {
	ID       string `json:"id"`
	Sequence uint64 `json:"sequence"`

	// Sources lists every source account and the amount actually debited
	// from it, including zero-amount entries, sorted by (shard, account).
	Sources []SweepSource `json:"sources"`

	DestinationShard   int    `json:"destination_shard"`
	DestinationAccount string `json:"destination_account"`

	// Total is the sum of all source amounts and the single credit applied
	// to the destination.
	Total int64 `json:"total"`

	Memo        []byte    `json:"memo,omitempty"`
	State       string    `json:"state"`
	CommittedAt time.Time `json:"committed_at"`
}

// Sweep is an alias for SweepRecord.
type Sweep = SweepRecord

// Collection is an alias for SweepRecord.
type Collection = SweepRecord

// SweepStatus describes the recovered state of a sweep identifier.
type SweepStatus struct {
	ID     string
	State  string
	Record *SweepRecord
	Legs   map[int]*SweepLeg
}

// CollectionStatus is an alias for SweepStatus.
type CollectionStatus = SweepStatus

// SweepLeg is the per-shard durable record written in one Pebble batch together
// with that shard's balance updates. Every participating shard holds exactly
// one leg for a sweep; source shards enumerate the accounts they debited and
// the destination shard records the single credit.
type SweepLeg struct {
	ID       string `json:"id"`
	Sequence uint64 `json:"sequence"`
	Shard    int    `json:"shard"`

	// Role is sweepRoleSource or sweepRoleDestination.
	Role string `json:"role"`

	// Entries lists the balance changes applied by this shard's commit batch.
	// A source shard lists each of its debited source accounts (zero-amount
	// entries included); the destination shard lists one credit entry.
	Entries []SweepLegEntry `json:"entries"`

	// SourceShards is the full sorted set of source shards as requested. It
	// is replicated on every leg so any leg can validate the whole group.
	SourceShards []int `json:"source_shards"`
	// SourceAccounts is the full canonical sorted set of every source
	// account as requested, replicated on every leg. A single surviving leg
	// therefore fully identifies the request's source set even when the
	// other shard batches were lost to a crash or torn WAL.
	SourceAccounts []AccountRef `json:"source_accounts"`
	// Destination is the full credited account reference, replicated on
	// every leg so a source-only partial group still detects a conflicting
	// reuse that changes the destination account.
	Destination AccountRef `json:"destination"`
	// DestinationShard is the credited shard, replicated on every leg.
	DestinationShard int `json:"destination_shard"`

	// Total is the sum of all source amounts, replicated on every leg.
	Total int64  `json:"total"`
	Memo  []byte `json:"memo,omitempty"`

	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
	Reason    string    `json:"reason,omitempty"`
}

// SweepLegEntry is one balance change inside a sweep leg.
type SweepLegEntry struct {
	Shard   int    `json:"shard"`
	Account string `json:"account"`
	// Amount is the positive moved amount; Delta is the signed balance change
	// applied in the shard's commit batch (negative on source shards, positive
	// on the destination shard).
	Amount int64 `json:"amount"`
	Delta  int64 `json:"delta"`
}

const (
	sweepRoleSource      = "source"
	sweepRoleDestination = "destination"
)

func sweepKey(id string) []byte {
	return []byte(sweepKeyPrefix + id)
}

// canonicalSweepRequest is the normalized fingerprint of a sweep request used
// for durable conflict detection.
type canonicalSweepRequest struct {
	sources     []AccountRef // unique, sorted by (shard, account)
	destination AccountRef
	memo        []byte
}

func canonicalizeSweepRequest(req SweepRequest) (canonicalSweepRequest, error) {
	seen := make(map[AccountRef]struct{}, len(req.Sources))
	sources := make([]AccountRef, 0, len(req.Sources))
	for _, ref := range req.Sources {
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		sources = append(sources, ref)
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].Shard != sources[j].Shard {
			return sources[i].Shard < sources[j].Shard
		}
		return sources[i].Account < sources[j].Account
	})
	if len(sources) == 0 {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep requires at least one source account", ErrInvalidRequest)
	}
	return canonicalSweepRequest{
		sources:     sources,
		destination: req.Destination,
		memo:        append([]byte(nil), req.Memo...),
	}, nil
}

// validateSweepRequest checks the externally visible request shape and returns
// its canonical fingerprint.
func validateSweepRequest(req SweepRequest, shardCount int) (canonicalSweepRequest, error) {
	if req.ID == "" {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep ID is empty", ErrInvalidRequest)
	}
	if len(req.ID) > 256 {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep ID longer than 256 bytes", ErrInvalidRequest)
	}
	if strings.ContainsAny(req.ID, "/\x00") {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep ID %q contains a forbidden separator", ErrInvalidRequest, req.ID)
	}
	canon, err := canonicalizeSweepRequest(req)
	if err != nil {
		return canonicalSweepRequest{}, err
	}
	for _, ref := range canon.sources {
		if err := checkAccountRef(ref, shardCount); err != nil {
			return canonicalSweepRequest{}, fmt.Errorf("source: %w", err)
		}
	}
	if err := checkAccountRef(req.Destination, shardCount); err != nil {
		return canonicalSweepRequest{}, fmt.Errorf("destination: %w", err)
	}
	sourceShards := make(map[int]struct{}, len(canon.sources))
	for _, ref := range canon.sources {
		sourceShards[int(ref.Shard)] = struct{}{}
		if ref == req.Destination {
			return canonicalSweepRequest{}, fmt.Errorf("%w: sweep destination must not be one of the source accounts", ErrInvalidRequest)
		}
	}
	if len(sourceShards) < 2 {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep sources must reside on at least two shards", ErrInvalidRequest)
	}
	if _, ok := sourceShards[int(req.Destination.Shard)]; ok {
		return canonicalSweepRequest{}, fmt.Errorf("%w: sweep destination must be on a shard without source accounts", ErrInvalidRequest)
	}
	return canon, nil
}

// Sweep executes one all-or-nothing collection of the source accounts'
// available balances into the destination account.
//
// Each source account contributes its available balance (book balance minus
// its active order reservations) at one common accounting instant; amounts
// reserved for orders stay in the source accounts. A source with zero
// available balance contributes nothing but still appears in the result.
//
// The sweep ID is the idempotency key: resending the identical request returns
// the original SweepRecord even if balances changed afterwards, while reusing
// the ID with another source set or destination returns ErrSweepIDConflict.
func (l *Ledger) Sweep(ctx context.Context, req SweepRequest) (*SweepRecord, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	canon, err := validateSweepRequest(req, len(l.shards))
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// The barrier read lock covers every shard leg commit so a freeze
	// checkpoint can never observe a half-applied sweep.
	l.gate.RLock()
	defer l.gate.RUnlock()

	// The sweep group can touch most shards; lease every shard for the
	// duration so neither a cutover nor an ID colliding on a non-participating
	// shard can invalidate the group reads.
	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	lockKeys := make([]string, 0, len(canon.sources)+1)
	for _, ref := range canon.sources {
		lockKeys = append(lockKeys, accountLockKey(int(ref.Shard), ref.Account))
	}
	lockKeys = append(lockKeys, accountLockKey(int(canon.destination.Shard), canon.destination.Account))
	unlockAccounts := l.accountLocks.Lock(lockKeys...)
	defer unlockAccounts()

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	legs, err := l.readSweepGroup(req.ID)
	if err != nil {
		return nil, err
	}
	if len(legs) > 0 {
		if record, complete := completeSweepGroup(req.ID, legs); complete {
			if !sweepRequestMatches(record, canon) {
				return nil, fmt.Errorf("%w: %s", ErrSweepIDConflict, req.ID)
			}
			return record, nil
		}
		// Refuse a conflicting request before any rollback: the existing
		// partial group belongs to a different source set or destination.
		if !sweepLegsMatchRequest(legs, canon) {
			return nil, fmt.Errorf("%w: %s", ErrSweepIDConflict, req.ID)
		}
		// A previous attempt of this same request left an incomplete group
		// (crash, torn WAL or a rollback that did not finish). Repair it
		// before touching the balances; the account locks are already held.
		if err := l.reconcileSweepGroupLocked(ctx, req.ID, legs); err != nil {
			return nil, fmt.Errorf("ledger: recover interrupted sweep %s: %w", req.ID, err)
		}
		legs = nil
	}

	// Determine every source's available balance at the same accounting
	// instant. The account locks serialize against withdrawals, transfers,
	// captures, authorizations, releases and other sweeps touching these
	// accounts.
	results := make([]SweepSource, 0, len(canon.sources))
	balances := make(map[AccountRef]int64, len(canon.sources))
	var total int64
	for _, ref := range canon.sources {
		db := l.shards[ref.Shard]
		balance, err := l.readBalanceLocked(db, ref.Account)
		if err != nil {
			return nil, err
		}
		held, err := l.sumOrderReserved(db, ref.Account)
		if err != nil {
			return nil, err
		}
		available := balance - held
		if available < 0 {
			return nil, fmt.Errorf("ledger: available balance for %d/%s is negative: balance=%d reserved=%d",
				ref.Shard, ref.Account, balance, held)
		}
		balances[ref] = balance
		results = append(results, SweepSource{Account: ref, Amount: available})
		if available > (1<<63-1)-total {
			return nil, fmt.Errorf("%w: sweep total would overflow", ErrInvalidRequest)
		}
		total += available
	}

	destinationDB := l.shards[canon.destination.Shard]
	destinationBalance, err := l.readBalanceLocked(destinationDB, canon.destination.Account)
	if err != nil {
		return nil, err
	}
	if destinationBalance > (1<<63-1)-total {
		return nil, fmt.Errorf("%w: destination balance would overflow", ErrInvalidRequest)
	}

	now := time.Now().UTC()
	sequence := l.sequence.Add(1)
	memo := cloneMemo(req.Memo)

	sourceShardSet := make(map[int]struct{})
	for _, ref := range canon.sources {
		sourceShardSet[int(ref.Shard)] = struct{}{}
	}
	sourceShards := make([]int, 0, len(sourceShardSet))
	for shard := range sourceShardSet {
		sourceShards = append(sourceShards, shard)
	}
	sort.Ints(sourceShards)
	sourceAccounts := append([]AccountRef(nil), canon.sources...)

	// Commit one atomic batch per source shard. Each batch debits every
	// source account hosted by the shard and writes that shard's sweep leg,
	// so the balance changes and the leg are atomic within the shard.
	committedSourceShards := make([]int, 0, len(sourceShards))
	for _, shard := range sourceShards {
		db := l.shards[shard]
		batch := db.NewBatch()
		var entries []SweepLegEntry
		for _, result := range results {
			if int(result.Account.Shard) != shard {
				continue
			}
			ref := result.Account
			next := balances[ref] - result.Amount
			if err := batch.Set(accountKey(ref.Account), encodeBalance(next), pebble.Sync); err != nil {
				_ = batch.Close()
				l.rollbackCommittedSweepShards(ctx, req.ID, committedSourceShards, "source batch construction failed")
				return nil, fmt.Errorf("ledger: stage source shard %d of sweep %s: %w", shard, req.ID, err)
			}
			entries = append(entries, SweepLegEntry{
				Shard:   shard,
				Account: ref.Account,
				Amount:  result.Amount,
				Delta:   -result.Amount,
			})
		}
		leg := &SweepLeg{
			ID:               req.ID,
			Sequence:         sequence,
			Shard:            shard,
			Role:             sweepRoleSource,
			Entries:          entries,
			SourceShards:     append([]int(nil), sourceShards...),
			SourceAccounts:   append([]AccountRef(nil), sourceAccounts...),
			Destination:      canon.destination,
			DestinationShard: int(canon.destination.Shard),
			Total:            total,
			Memo:             memo,
			State:            transferStateCommitted,
			UpdatedAt:        now,
		}
		if err := setBatchJSON(batch, sweepKey(req.ID), leg); err != nil {
			_ = batch.Close()
			l.rollbackCommittedSweepShards(ctx, req.ID, committedSourceShards, "source leg encoding failed")
			return nil, fmt.Errorf("ledger: encode source leg of sweep %s: %w", req.ID, err)
		}
		if err := batch.Commit(pebble.Sync); err != nil {
			_ = batch.Close()
			l.rollbackCommittedSweepShards(ctx, req.ID, committedSourceShards, "source commit failed")
			return nil, fmt.Errorf("ledger: commit source shard %d of sweep %s: %w", shard, req.ID, err)
		}
		_ = batch.Close()
		committedSourceShards = append(committedSourceShards, shard)
	}

	// The destination batch credits the headquarters account and writes the
	// final leg. If it fails, undo every committed source batch; recovery
	// reconciliation covers the case where this rollback also fails or the
	// process dies first.
	destinationLeg := &SweepLeg{
		ID:       req.ID,
		Sequence: sequence,
		Shard:    int(canon.destination.Shard),
		Role:     sweepRoleDestination,
		Entries: []SweepLegEntry{{
			Shard:   int(canon.destination.Shard),
			Account: canon.destination.Account,
			Amount:  total,
			Delta:   total,
		}},
		SourceShards:     append([]int(nil), sourceShards...),
		SourceAccounts:   append([]AccountRef(nil), sourceAccounts...),
		Destination:      canon.destination,
		DestinationShard: int(canon.destination.Shard),
		Total:            total,
		Memo:             memo,
		State:            transferStateCommitted,
		UpdatedAt:        now,
	}
	if err := l.commitSweepDestination(destinationDB, canon.destination.Account,
		destinationBalance+total, destinationLeg); err != nil {
		l.rollbackCommittedSweepShards(ctx, req.ID, committedSourceShards, "destination commit failed")
		return nil, fmt.Errorf("ledger: commit destination of sweep %s and rolled back sources: %w", req.ID, err)
	}

	return sweepRecordFromLegs(req.ID, sequence, results, canon.destination, total, memo, now), nil
}

// Collect is an alias for Sweep.
func (l *Ledger) Collect(ctx context.Context, req SweepRequest) (*SweepRecord, error) {
	return l.Sweep(ctx, req)
}

// CollectFunds is an alias for Sweep.
func (l *Ledger) CollectFunds(ctx context.Context, req SweepRequest) (*SweepRecord, error) {
	return l.Sweep(ctx, req)
}

// Gather is an alias for Sweep.
func (l *Ledger) Gather(ctx context.Context, req SweepRequest) (*SweepRecord, error) {
	return l.Sweep(ctx, req)
}

func (l *Ledger) commitSweepDestination(db *pebble.DB, account string, newBalance int64, leg *SweepLeg) error {
	batch := db.NewBatch()
	defer batch.Close()
	if err := batch.Set(accountKey(account), encodeBalance(newBalance), pebble.Sync); err != nil {
		return err
	}
	if err := setBatchJSON(batch, sweepKey(leg.ID), leg); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// rollbackCommittedSweepShards reverses the source legs already committed in a
// failed live attempt. Errors are returned to the caller; any leg that cannot
// be repaired here is resolved by startup/freeze reconciliation. Callers hold
// the account locks.
func (l *Ledger) rollbackCommittedSweepShards(ctx context.Context, id string, shards []int, reason string) {
	for _, shard := range shards {
		if err := ctx.Err(); err != nil {
			return
		}
		value, err := dbGet(l.shards[shard], sweepKey(id))
		if err != nil {
			continue
		}
		leg, err := decodeJSON[SweepLeg](value)
		if err != nil {
			continue
		}
		if leg.State != transferStateCommitted {
			continue
		}
		_ = l.reverseSweepLeg(l.shards[shard], leg, reason)
	}
}

func sweepRecordFromLegs(
	id string,
	sequence uint64,
	results []SweepSource,
	destination AccountRef,
	total int64,
	memo []byte,
	now time.Time,
) *SweepRecord {
	sources := append([]SweepSource(nil), results...)
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].Account.Shard != sources[j].Account.Shard {
			return sources[i].Account.Shard < sources[j].Account.Shard
		}
		return sources[i].Account.Account < sources[j].Account.Account
	})
	return &SweepRecord{
		ID:                 id,
		Sequence:           sequence,
		Sources:            sources,
		DestinationShard:   int(destination.Shard),
		DestinationAccount: destination.Account,
		Total:              total,
		Memo:               cloneMemo(memo),
		State:              transferStateCommitted,
		CommittedAt:        now,
	}
}

// sweepRequestMatches reports whether a completed record is the durable result
// of the given request fingerprint. Amounts are not part of the request: the
// sweep takes whatever each source's available balance is at execution time.
func sweepRequestMatches(record *SweepRecord, canon canonicalSweepRequest) bool {
	if len(record.Sources) != len(canon.sources) {
		return false
	}
	for i, ref := range canon.sources {
		if record.Sources[i].Account != ref {
			return false
		}
	}
	if record.DestinationShard != int(canon.destination.Shard) ||
		record.DestinationAccount != canon.destination.Account {
		return false
	}
	return bytes.Equal(record.Memo, canon.memo)
}

// sweepLegsMatchRequest reports whether durable legs (possibly aborted) were
// written by an equivalent request. Every leg replicates the full request
// fingerprint (every source account, destination and memo), so even a single
// surviving leg decides the conflict.
func sweepLegsMatchRequest(legs map[int]*SweepLeg, canon canonicalSweepRequest) bool {
	if len(legs) == 0 {
		return false
	}
	expectedSourceAccounts := append([]AccountRef(nil), canon.sources...)
	expectedSourceShards := canonicalSourceShards(canon)
	for shard, leg := range legs {
		if leg == nil || leg.Shard != shard {
			return false
		}
		if !bytes.Equal(leg.Memo, canon.memo) {
			return false
		}
		if leg.Destination != canon.destination ||
			leg.DestinationShard != int(canon.destination.Shard) {
			return false
		}
		if !equalInts(leg.SourceShards, expectedSourceShards) {
			return false
		}
		if !equalAccountRefs(leg.SourceAccounts, expectedSourceAccounts) {
			return false
		}
		switch leg.Role {
		case sweepRoleSource, sweepRoleDestination:
		default:
			return false
		}
		if leg.Role == sweepRoleDestination {
			if len(leg.Entries) != 1 || leg.Entries[0].Account != canon.destination.Account ||
				leg.Entries[0].Shard != int(canon.destination.Shard) {
				return false
			}
		}
	}
	return true
}

func equalAccountRefs(a, b []AccountRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func canonicalSourceShards(canon canonicalSweepRequest) []int {
	seen := make(map[int]struct{})
	var shards []int
	for _, ref := range canon.sources {
		shard := int(ref.Shard)
		if _, ok := seen[shard]; ok {
			continue
		}
		seen[shard] = struct{}{}
		shards = append(shards, shard)
	}
	sort.Ints(shards)
	return shards
}

// readSweepGroup reads every durable leg of id from all shards.
func (l *Ledger) readSweepGroup(id string) (map[int]*SweepLeg, error) {
	legs := make(map[int]*SweepLeg)
	for shard, db := range l.shards {
		value, err := dbGet(db, sweepKey(id))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read sweep %s from shard %d: %w", id, shard, err)
		}
		leg, err := decodeJSON[SweepLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}
	return legs, nil
}

// completeSweepGroup returns the aggregate record only when the group has one
// committed source leg per requested source shard plus one committed
// destination leg, all mutually consistent.
func completeSweepGroup(id string, legs map[int]*SweepLeg) (*SweepRecord, bool) {
	var destination *SweepLeg
	sourcesByShard := make(map[int]*SweepLeg)
	var sourceShards []int
	var sourceAccounts []AccountRef
	var destinationRef AccountRef
	var haveDestinationRef bool
	var total int64
	var sequence uint64
	var memo []byte
	committedAt := time.Time{}

	for shard, leg := range legs {
		if leg == nil || leg.ID != id || leg.State != transferStateCommitted {
			return nil, false
		}
		if leg.Shard != shard {
			return nil, false
		}
		if len(leg.SourceShards) < 2 {
			return nil, false
		}
		if len(leg.SourceAccounts) < len(leg.SourceShards) {
			return nil, false
		}
		if leg.Total < 0 {
			return nil, false
		}
		if !sortedUniqueShards(leg.SourceShards) {
			return nil, false
		}
		// Every leg must agree on the group shape, sequence, total and memo.
		if sequence == 0 {
			sequence = leg.Sequence
			total = leg.Total
			memo = append([]byte(nil), leg.Memo...)
			sourceShards = append([]int(nil), leg.SourceShards...)
			sourceAccounts = append([]AccountRef(nil), leg.SourceAccounts...)
			destinationRef = leg.Destination
			haveDestinationRef = true
		} else if leg.Sequence != sequence || leg.Total != total ||
			!bytes.Equal(leg.Memo, memo) || !equalInts(leg.SourceShards, sourceShards) ||
			!equalAccountRefs(leg.SourceAccounts, sourceAccounts) ||
			leg.Destination != destinationRef {
			return nil, false
		}
		if !haveDestinationRef || leg.DestinationShard != int(destinationRef.Shard) {
			return nil, false
		}
		// The destination shard never hosts a source account.
		if containsInt(sourceShards, leg.DestinationShard) {
			return nil, false
		}
		if committedAt.IsZero() || leg.UpdatedAt.After(committedAt) {
			committedAt = leg.UpdatedAt
		}
		switch leg.Role {
		case sweepRoleSource:
			if _, exists := sourcesByShard[shard]; exists {
				return nil, false
			}
			if shard == leg.DestinationShard {
				return nil, false
			}
			for _, entry := range leg.Entries {
				if entry.Shard != shard || entry.Amount < 0 || entry.Delta != -entry.Amount {
					return nil, false
				}
			}
			sourcesByShard[shard] = leg
		case sweepRoleDestination:
			if destination != nil {
				return nil, false
			}
			if shard != leg.DestinationShard || len(leg.Entries) != 1 {
				return nil, false
			}
			entry := leg.Entries[0]
			if entry.Shard != shard || entry.Account != destinationRef.Account ||
				entry.Amount != leg.Total || entry.Delta != leg.Total {
				return nil, false
			}
			destination = leg
		default:
			return nil, false
		}
	}

	if destination == nil || len(sourcesByShard) != len(sourceShards) {
		return nil, false
	}
	for _, shard := range sourceShards {
		leg, ok := sourcesByShard[shard]
		if !ok {
			return nil, false
		}
		if leg.DestinationShard != destination.Shard {
			return nil, false
		}
	}

	// Reconstruct the per-source result and verify the conserved total.
	var results []SweepSource
	var summed int64
	for _, shard := range sourceShards {
		leg := sourcesByShard[shard]
		for _, entry := range leg.Entries {
			results = append(results, SweepSource{
				Account: AccountRef{Shard: ShardID(entry.Shard), Account: entry.Account},
				Amount:  entry.Amount,
			})
			summed += entry.Amount
		}
	}
	if summed != total {
		return nil, false
	}
	sort.Slice(results, func(i, j int) bool {
		if results[i].Account.Shard != results[j].Account.Shard {
			return results[i].Account.Shard < results[j].Account.Shard
		}
		return results[i].Account.Account < results[j].Account.Account
	})
	// The debited accounts must be exactly the fingerprinted source set.
	reconstructedAccounts := make([]AccountRef, 0, len(results))
	for _, result := range results {
		reconstructedAccounts = append(reconstructedAccounts, result.Account)
	}
	if !equalAccountRefs(reconstructedAccounts, sourceAccounts) {
		return nil, false
	}
	return &SweepRecord{
		ID:                 id,
		Sequence:           sequence,
		Sources:            results,
		DestinationShard:   destination.Shard,
		DestinationAccount: destination.Entries[0].Account,
		Total:              total,
		Memo:               cloneMemo(memo),
		State:              transferStateCommitted,
		CommittedAt:        committedAt,
	}, true
}

func sortedUniqueShards(shards []int) bool {
	for i := 1; i < len(shards); i++ {
		if shards[i-1] >= shards[i] {
			return false
		}
	}
	return len(shards) > 0
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func containsInt(values []int, target int) bool {
	for _, v := range values {
		if v == target {
			return true
		}
	}
	return false
}

func scanShardSweepLegs(db *pebble.DB) (map[string]*SweepLeg, error) {
	prefix := []byte(sweepKeyPrefix)
	iter, err := db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: prefixEnd(prefix),
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	legs := make(map[string]*SweepLeg)
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if !bytes.HasPrefix(key, prefix) {
			continue
		}
		id := string(key[len(prefix):])
		leg, err := decodeJSON[SweepLeg](iter.Value())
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

func (l *Ledger) scanSweepGroups(ctx context.Context) (map[string]map[int]*SweepLeg, error) {
	groups := make(map[string]map[int]*SweepLeg)
	for shard, db := range l.shards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		legs, err := scanShardSweepLegs(db)
		if err != nil {
			return nil, fmt.Errorf("ledger: scan sweeps on shard %d: %w", shard, err)
		}
		for id, leg := range legs {
			group, ok := groups[id]
			if !ok {
				group = make(map[int]*SweepLeg)
				groups[id] = group
			}
			group[shard] = leg
		}
	}
	return groups, nil
}

// reconcileSweeps repairs all interrupted sweep groups. Complete groups are
// left alone; every other group has its committed legs reversed atomically
// with aborted markers, so an interrupted sweep leaves no debit and no credit.
func (l *Ledger) reconcileSweeps(ctx context.Context) error {
	groups, err := l.scanSweepGroups(ctx)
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
		if _, complete := completeSweepGroup(id, groups[id]); complete {
			continue
		}
		if err := l.reconcileSweepGroup(ctx, id, groups[id]); err != nil {
			return fmt.Errorf("ledger: reconcile sweep %s: %w", id, err)
		}
	}
	return nil
}

// reconcileSweepGroup locks the accounts referenced by the group and repairs
// it. Used by startup, freeze and cutover reconciliation.
func (l *Ledger) reconcileSweepGroup(ctx context.Context, id string, legs map[int]*SweepLeg) error {
	lockKeys := sweepGroupLockKeys(legs)
	unlock := l.accountLocks.Lock(lockKeys...)
	defer unlock()
	return l.reconcileSweepGroupLocked(ctx, id, legs)
}

func sweepGroupLockKeys(legs map[int]*SweepLeg) []string {
	seen := make(map[string]struct{})
	var keys []string
	for shard, leg := range legs {
		if leg == nil || leg.ID == "" {
			continue
		}
		for _, entry := range leg.Entries {
			key := accountLockKey(shard, entry.Account)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	return keys
}

// reconcileSweepGroupLocked repairs a group while its account locks are held
// (used both by global reconciliation and by the targeted Sweep retry path).
func (l *Ledger) reconcileSweepGroupLocked(ctx context.Context, id string, legs map[int]*SweepLeg) error {
	committed := make([]*SweepLeg, 0, len(legs))
	for shard, leg := range legs {
		if leg == nil || leg.ID != id {
			continue
		}
		if leg.Shard != shard {
			return fmt.Errorf("ledger: sweep %s leg shard mismatch: map key %d record shard %d", id, shard, leg.Shard)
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
		if err := l.reverseSweepLeg(l.shards[leg.Shard], leg, "incomplete sweep recovery"); err != nil {
			return err
		}
	}
	return nil
}

// reverseSweepLeg applies the inverse of every balance change in a committed
// sweep leg in one atomic batch and marks the leg aborted. Callers hold the
// account locks or run inside a quiescent recovery barrier.
func (l *Ledger) reverseSweepLeg(db *pebble.DB, leg *SweepLeg, reason string) error {
	batch := db.NewBatch()
	defer batch.Close()
	for _, entry := range leg.Entries {
		current, err := l.readBalanceLocked(db, entry.Account)
		if err != nil {
			return err
		}
		reversed := current - entry.Delta
		if reversed < 0 {
			return fmt.Errorf("ledger: reverse sweep %s leg on %d/%s would produce negative balance %d",
				leg.ID, entry.Shard, entry.Account, reversed)
		}
		if err := batch.Set(accountKey(entry.Account), encodeBalance(reversed), pebble.Sync); err != nil {
			return err
		}
	}
	aborted := *leg
	aborted.State = transferStateAborted
	aborted.Reason = reason
	aborted.UpdatedAt = time.Now().UTC()
	if err := setBatchJSON(batch, sweepKey(leg.ID), &aborted); err != nil {
		return err
	}
	return batch.Commit(pebble.Sync)
}

// SweepStatus reads all durable legs of a sweep identifier from the active
// shards.
func (l *Ledger) SweepStatus(ctx context.Context, id string) (*SweepStatus, error) {
	if err := l.checkOpen(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, fmt.Errorf("%w: sweep ID is empty", ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	unlockShards := l.leaseAllShardsRead()
	defer unlockShards()

	legs, err := l.readSweepGroup(id)
	if err != nil {
		return nil, err
	}
	status := &SweepStatus{ID: id, Legs: legs}
	if record, ok := completeSweepGroup(id, legs); ok {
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

// GetSweep returns the durable result of a complete sweep.
func (l *Ledger) GetSweep(ctx context.Context, id string) (*SweepRecord, error) {
	status, err := l.SweepStatus(ctx, id)
	if err != nil {
		return nil, err
	}
	if status.Record == nil {
		return nil, fmt.Errorf("%w: %s", ErrSweepNotFound, id)
	}
	return status.Record, nil
}

// GetCollection is an alias for GetSweep.
func (l *Ledger) GetCollection(ctx context.Context, id string) (*SweepRecord, error) {
	return l.GetSweep(ctx, id)
}

// --- Freeze view support for sweeps ---

// Sweep returns a complete sweep visible in the freeze. A sweep that was only
// partially committed at the barrier is absent and returns ErrSweepNotFound.
func (v *FreezeView) Sweep(id string) (*SweepRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	if id == "" {
		return nil, fmt.Errorf("%w: sweep ID is empty", ErrInvalidRequest)
	}
	legs := make(map[int]*SweepLeg, len(v.session.dbs))
	for shard, db := range v.session.dbs {
		value, err := dbGet(db, sweepKey(id))
		if isNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("ledger: read frozen sweep %s from shard %d: %w", id, shard, err)
		}
		leg, err := decodeJSON[SweepLeg](value)
		if err != nil {
			return nil, err
		}
		legs[shard] = leg
	}
	record, ok := completeSweepGroup(id, legs)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not complete in freeze %q", ErrSweepNotFound, id, v.name)
	}
	return record, nil
}

// Collection is an alias for FreezeView.Sweep.
func (v *FreezeView) Collection(id string) (*SweepRecord, error) {
	return v.Sweep(id)
}

// Sweeps returns every complete sweep visible in the freeze, sorted by sweep
// ID. Incomplete groups cannot occur in a published freeze and are skipped
// defensively so audit readers never report a half-applied collection.
func (v *FreezeView) Sweeps() ([]SweepRecord, error) {
	if v == nil || v.session == nil {
		return nil, ErrClosed
	}
	groups := make(map[string]map[int]*SweepLeg)
	for shard, db := range v.session.dbs {
		legs, err := scanShardSweepLegs(db)
		if err != nil {
			return nil, err
		}
		for id, leg := range legs {
			group, ok := groups[id]
			if !ok {
				group = make(map[int]*SweepLeg)
				groups[id] = group
			}
			group[shard] = leg
		}
	}
	records := make([]SweepRecord, 0, len(groups))
	for id, legs := range groups {
		record, ok := completeSweepGroup(id, legs)
		if !ok {
			continue
		}
		records = append(records, *record)
	}
	sort.Slice(records, func(i, j int) bool { return records[i].ID < records[j].ID })
	return records, nil
}

// Collections is an alias for FreezeView.Sweeps.
func (v *FreezeView) Collections() ([]SweepRecord, error) {
	return v.Sweeps()
}
