package reader

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Data Structures
type Entry struct {
	TenantID      uuid.UUID
	TransactionID uuid.UUID
	AccountID     uuid.UUID
	Amount        string
}

type Balance struct {
	TenantID  uuid.UUID
	AccountID uuid.UUID
	Amount    string
}

type LedgerReader struct {
	pool *pgxpool.Pool
}

func NewLedgerReader(pool *pgxpool.Pool) *LedgerReader {
	return &LedgerReader{pool: pool}
}

// StreamEntries iterates over ALL entries. 
// In production, this would accept a cursor/time-range.
// For this scope, we stream everything.
func (r *LedgerReader) StreamEntries(ctx context.Context, ch chan<- Entry) error {
	defer close(ch)

	// Streaming Query
	// Order by TransactionID to group them for Conservation Check logic easier?
	// or just stream raw? 
	// To check "Sum per TX == 0", ordering by TX ID is very helpful.
	query := `SELECT tenant_id, transaction_id, account_id, amount FROM ledger_entries ORDER BY transaction_id`
	
	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return fmt.Errorf("query entries: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var e Entry
		if err := rows.Scan(&e.TenantID, &e.TransactionID, &e.AccountID, &e.Amount); err != nil {
			return err
		}
		
		select {
		case ch <- e:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return rows.Err()
}

// StreamBalances iterates over ALL balances.
func (r *LedgerReader) StreamBalances(ctx context.Context, ch chan<- Balance) error {
	defer close(ch)
	
	query := `SELECT tenant_id, account_id, balance FROM balances`
	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return fmt.Errorf("query balances: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var b Balance
		if err := rows.Scan(&b.TenantID, &b.AccountID, &b.Amount); err != nil {
			return err
		}
		select {
		case ch <- b:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return rows.Err()
}

// GetAccountEntrySum returns the sum of all entries for specific account.
// Used for "Integrity Check" (Balance == Sum(Entries)).
// Expensive if done one-by-one. 
// Better: Stream Both and Match? Or Stream Entries, group by Account?
// With "ORDER BY transaction_id" in StreamEntries, we can't easily group by Account.
// We need a separate query: "SELECT account_id, SUM(amount) FROM ledger_entries GROUP BY account_id"
// But that is expensive on huge table. 
// Strict approach: Invariant Check usually runs on Data Warehouse or via MapReduce.
// For "Service", we can support on-demand single check or batch.
// Let's implement Batch Sum Verification.
func (r *LedgerReader) StreamEntrySumsByAccount(ctx context.Context, ch chan<- Balance) error {
	defer close(ch)
	query := `SELECT tenant_id, account_id, SUM(amount) FROM ledger_entries GROUP BY tenant_id, account_id`
	rows, err := r.pool.Query(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	
	for rows.Next() {
		var b Balance
		// scan sum directly into Amount string? Postgres SUM returns numeric.
		if err := rows.Scan(&b.TenantID, &b.AccountID, &b.Amount); err != nil {
			return err
		}
		select {
		case ch <- b:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return rows.Err()
}
