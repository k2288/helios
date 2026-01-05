package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/helios/backend/services/ledger/internal/core"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool}
}

// Execute is the entry point for all Domain Commands.
// It enforces the strict transaction script.
func (s *PostgresStore) Execute(ctx context.Context, cmd core.DomainCommand) (*core.Transaction, []*core.Entry, error) {
	switch c := cmd.(type) {
	case core.ReserveCommand:
		return s.executeReserve(ctx, c)
	case core.CreateAccountCommand:
		return s.executeCreateAccount(ctx, c)
	case core.TradeCmd:
		return s.executeTrade(ctx, c)
	default:
		return nil, nil, fmt.Errorf("unknown command type: %T", cmd)
	}
}

func (s *PostgresStore) executeTrade(ctx context.Context, cmd core.TradeCmd) (*core.Transaction, []*core.Entry, error) {
	// 1. Idempotency
	existing, err := s.checkIdempotency(ctx, cmd.TenantID, cmd.MatchID.String())
	if err != nil {
		return nil, nil, err
	}
	if existing != nil {
		return existing, nil, core.ErrIdempotencyHit
	}

	// 2. Parse Data
	parts := strings.Split(cmd.Symbol, "-")
	if len(parts) != 2 {
		return nil, nil, fmt.Errorf("invalid symbol format: %s", cmd.Symbol)
	}
	baseCcy, quoteCcy := parts[0], parts[1]

	qty, ok := new(big.Int).SetString(cmd.Quantity, 10)
	if !ok {
		return nil, nil, core.ErrInvalidAmount
	}
	price, ok := new(big.Int).SetString(cmd.Price, 10)
	if !ok {
		return nil, nil, core.ErrInvalidAmount
	}
	quoteAmt := new(big.Int).Mul(qty, price) // Simple mul, assuming integer units

	// 3. Begin TX
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)

	// 4. Resolve 4 Accounts
	// Maker is SELLING Base? Check Side.
	// Assumption: MakerSide="SELL" -> Maker gives Base, gets Quote.
	//             MakerSide="BUY"  -> Maker gives Quote, gets Base.
	// Correspondingly for Taker.
	
	var makerGiveCcy, makerGetCcy string
	var makerGiveAmt, makerGetAmt *big.Int
	
	if cmd.MakerSide == "SELL" {
		makerGiveCcy = baseCcy
		makerGetCcy = quoteCcy
		makerGiveAmt = qty
		makerGetAmt = quoteAmt
	} else { // BUY
		makerGiveCcy = quoteCcy
		makerGetCcy = baseCcy
		makerGiveAmt = quoteAmt
		makerGetAmt = qty
	}

	// Taker is opposite
	takerGiveCcy := makerGetCcy
	takerGetCcy := makerGiveCcy
	takerGiveAmt := makerGetAmt
	takerGetAmt := makerGiveAmt

	// Need: MakerLocked(Give), MakerAvl(Get), TakerLocked(Give), TakerAvl(Get)
	// Actually, usually settlement involves unlocking the 'Give' amount (which was reserved).
	// So we need:
	// Maker Give Account (LCK)
	// Maker Get Account (AVL)
	// Taker Give Account (LCK)
	// Taker Get Account (AVL)
	
	makerGiveAccID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.MakerUserID, makerGiveCcy, "LCK")
	if err != nil { return nil, nil, err }
	makerGetAccID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.MakerUserID, makerGetCcy, "AVL")
	if err != nil { return nil, nil, err }
	
	takerGiveAccID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.TakerUserID, takerGiveCcy, "LCK")
	if err != nil { return nil, nil, err }
	takerGetAccID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.TakerUserID, takerGetCcy, "AVL")
	if err != nil { return nil, nil, err }
	
	if makerGiveAccID==uuid.Nil || makerGetAccID==uuid.Nil || takerGiveAccID==uuid.Nil || takerGetAccID==uuid.Nil {
		return nil, nil, core.ErrAccountNotFound
	}

	// 5. Lock (Deterministic Sort)
	lockIDs := []uuid.UUID{makerGiveAccID, makerGetAccID, takerGiveAccID, takerGetAccID}
	sort.Slice(lockIDs, func(i, j int) bool {
		return lockIDs[i].String() < lockIDs[j].String()
	})
	
	balances, err := s.lockBalancesForUpdate(ctx, tx, cmd.TenantID, lockIDs)
	if err != nil {
		return nil, nil, err
	}

	// 6. Validation (Check Locked Funds)
	// Maker has enough locked?
	makerGiveBal := balances[makerGiveAccID]
	curMakerGive, _ := new(big.Int).SetString(makerGiveBal.Amount, 10)
	if curMakerGive.Cmp(makerGiveAmt) < 0 {
		return nil, nil, core.ErrInsufficientFunds // Maker didn't have enough locked? Fatal usually.
	}
	
	// Taker has enough locked?
	takerGiveBal := balances[takerGiveAccID]
	curTakerGive, _ := new(big.Int).SetString(takerGiveBal.Amount, 10)
	if curTakerGive.Cmp(takerGiveAmt) < 0 {
		return nil, nil, core.ErrInsufficientFunds
	}

	// 7. Update State
	now := time.Now()
	txID := uuid.New() // Use MatchID? No, Ledger has own ID, MatchID is key.
	
	txHeader := &core.Transaction{
		TenantID: cmd.TenantID, ID: txID, IdempotencyKey: cmd.MatchID.String(),
		Type: core.TxTypeTrade, Status: "SETTLED", CreatedAt: now,
	}

	// Entries & Balance Updates
	var entries []*core.Entry
	var balsToUpd []*core.Balance
	
	// Maker Give (Debit LCK)
	entries = append(entries, &core.Entry{
		TenantID: cmd.TenantID, TransactionID: txID, AccountID: makerGiveAccID,
		Amount: new(big.Int).Neg(makerGiveAmt).String(), Sequence: 1,
	})
	makerGiveBal.Amount = new(big.Int).Sub(curMakerGive, makerGiveAmt).String()
	makerGiveBal.Version++
	balsToUpd = append(balsToUpd, makerGiveBal)
	
	// Maker Get (Credit AVL)
	makerGetBal := balances[makerGetAccID]
	curMakerGet, _ := new(big.Int).SetString(makerGetBal.Amount, 10)
	entries = append(entries, &core.Entry{
		TenantID: cmd.TenantID, TransactionID: txID, AccountID: makerGetAccID,
		Amount: makerGetAmt.String(), Sequence: 2,
	})
	makerGetBal.Amount = new(big.Int).Add(curMakerGet, makerGetAmt).String()
	makerGetBal.Version++
	balsToUpd = append(balsToUpd, makerGetBal)

	// Taker Give (Debit LCK)
	entries = append(entries, &core.Entry{
		TenantID: cmd.TenantID, TransactionID: txID, AccountID: takerGiveAccID,
		Amount: new(big.Int).Neg(takerGiveAmt).String(), Sequence: 3,
	})
	takerGiveBal.Amount = new(big.Int).Sub(curTakerGive, takerGiveAmt).String()
	takerGiveBal.Version++
	balsToUpd = append(balsToUpd, takerGiveBal)
	
	// Taker Get (Credit AVL)
	takerGetBal := balances[takerGetAccID]
	curTakerGet, _ := new(big.Int).SetString(takerGetBal.Amount, 10)
	entries = append(entries, &core.Entry{
		TenantID: cmd.TenantID, TransactionID: txID, AccountID: takerGetAccID,
		Amount: takerGetAmt.String(), Sequence: 4,
	})
	takerGetBal.Amount = new(big.Int).Add(curTakerGet, takerGetAmt).String()
	takerGetBal.Version++
	balsToUpd = append(balsToUpd, takerGetBal)

	// 8. Persist
	if err := s.insertTransaction(ctx, tx, txHeader); err != nil {
		return nil, nil, err
	}
	if err := s.insertEntries(ctx, tx, entries); err != nil {
		return nil, nil, err
	}
	if err := s.updateBalances(ctx, tx, balsToUpd); err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}

	return txHeader, entries, nil
}

func (s *PostgresStore) executeCreateAccount(ctx context.Context, cmd core.CreateAccountCommand) (*core.Transaction, []*core.Entry, error) {
	// Atomic Create Account + Balance
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(ctx)

	accID := uuid.New()
	
	// Insert Account
	_, err = tx.Exec(ctx, `
		INSERT INTO accounts (tenant_id, id, user_id, currency, type)
		VALUES ($1, $2, $3, $4, $5)
	`, cmd.TenantID, accID, cmd.UserID, cmd.Currency, cmd.Type)
	if err != nil {
		return nil, nil, fmt.Errorf("insert account: %w", err)
	}

	// Insert Balance
	_, err = tx.Exec(ctx, `
		INSERT INTO balances (tenant_id, account_id, balance, version, last_transaction_id)
		VALUES ($1, $2, $3, $4, $5)
	`, cmd.TenantID, accID, "0", 0, uuid.Nil)
	if err != nil {
		return nil, nil, fmt.Errorf("insert balance: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	
	// CreateAccount doesn't produce a Transaction/Entries in this model, 
	// or we could return a dummy one. Interface expects *Transaction.
	// We return nil, nil, nil which indicates success but no ledger event.
	return nil, nil, nil
}

func (s *PostgresStore) executeReserve(ctx context.Context, cmd core.ReserveCommand) (*core.Transaction, []*core.Entry, error) {
	// 1. Idempotency Check (Fast Path)
	// Query ledger_transactions by key. If exists -> return stored result.
	existing, err := s.checkIdempotency(ctx, cmd.TenantID, cmd.IdempotencyKey)
	if err != nil {
		return nil, nil, fmt.Errorf("idempotency check: %w", err)
	}
	if existing != nil {
		// Return existing transaction. Entries are not typically returned on idempotency hit needed?
		// The interface returns `*Transaction, []*Entry`.
		// If we need entries, we'd query them. For now returning Tx is usually enough signal.
		// Or we return ErrIdempotencyHit with data.
		return existing, nil, core.ErrIdempotencyHit
	}

	// 2. Begin Transaction
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// 3. Lock Balances FIRST (Deterministic Order)
	// We need User:AVL and User:LCK
	// To lock, we need account IDs. We must fetch them first.
	// This is a "Read before Lock" pattern which is generally safe IF we lock immediately after.
	// Or we assume IDs are passed? Command has UserID.
	
	// A. Resolve Account IDs
	avlID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.UserID, cmd.Currency, "AVL")
	if err != nil {
		return nil, nil, err
	}
	lckID, err := s.getAccountID(ctx, tx, cmd.TenantID, cmd.UserID, cmd.Currency, "LCK")
	if err != nil {
		return nil, nil, err
	}
	if avlID == uuid.Nil || lckID == uuid.Nil {
		return nil, nil, core.ErrAccountNotFound
	}

	// B. Lock (Order by ID)
	lockIDs := []uuid.UUID{avlID, lckID}
	sort.Slice(lockIDs, func(i, j int) bool {
		return lockIDs[i].String() < lockIDs[j].String()
	})

	balances, err := s.lockBalancesForUpdate(ctx, tx, cmd.TenantID, lockIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("lock balances: %w", err)
	}

	// 4. Validate Invariants (Business Logic inside Store as requested)
	// Check AVL Balance >= Amount
	balAvl := balances[avlID]
	
	currentAvl, _ := new(big.Int).SetString(balAvl.Amount, 10)
	reserveAmt, _ := new(big.Int).SetString(cmd.Amount, 10)

	if currentAvl.Cmp(reserveAmt) < 0 {
		return nil, nil, core.ErrInsufficientFunds
	}

	// 5. Prepare Changes
	txID := uuid.New()
	now := time.Now()

	// Transaction Header
	txHeader := &core.Transaction{
		TenantID:       cmd.TenantID,
		ID:             txID,
		IdempotencyKey: cmd.IdempotencyKey,
		Type:           core.TxTypeReserve,
		Status:         "POSTED",
		CreatedAt:      now,
	}

	// Entries
	// Debit AVL (-Amount)
	entry1 := &core.Entry{
		TenantID:      cmd.TenantID,
		TransactionID: txID,
		AccountID:     avlID,
		Amount:        new(big.Int).Neg(reserveAmt).String(),
		Sequence:      1,
	}
	// Credit LCK (+Amount)
	entry2 := &core.Entry{
		TenantID:      cmd.TenantID,
		TransactionID: txID,
		AccountID:     lckID,
		Amount:        reserveAmt.String(),
		Sequence:      2,
	}
	entries := []*core.Entry{entry1, entry2}

	// Update Memory Balances for Persist
	// AVL -= Amount
	newAvl := new(big.Int).Sub(currentAvl, reserveAmt)
	balAvl.Amount = newAvl.String()
	balAvl.Version++

	// LCK += Amount
	balLck := balances[lckID]
	currentLck, _ := new(big.Int).SetString(balLck.Amount, 10)
	newLck := new(big.Int).Add(currentLck, reserveAmt)
	balLck.Amount = newLck.String()
	balLck.Version++

	// 6. Persist (Insert Tx, Insert Entries, Update Balances)
	if err := s.insertTransaction(ctx, tx, txHeader); err != nil {
		// Handle Unique Violation for Idempotency Race
		// pgx error code check '23505'
		return nil, nil, fmt.Errorf("insert tx: %w", err)
	}
	if err := s.insertEntries(ctx, tx, entries); err != nil {
		return nil, nil, fmt.Errorf("insert entries: %w", err)
	}
	if err := s.updateBalances(ctx, tx, []*core.Balance{balAvl, balLck}); err != nil {
		return nil, nil, fmt.Errorf("update balances: %w", err)
	}

	// 7. Commit
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("commit: %w", err)
	}

	return txHeader, entries, nil
}

// -----------------------------------------------------------------------------
// Internal Helpers
// -----------------------------------------------------------------------------

func (s *PostgresStore) checkIdempotency(ctx context.Context, tenantID uuid.UUID, key string) (*core.Transaction, error) {
	query := `SELECT id, status FROM ledger_transactions WHERE tenant_id=$1 AND idempotency_key=$2`
	row := s.pool.QueryRow(ctx, query, tenantID, key)
	var id uuid.UUID
	var status string
	err := row.Scan(&id, &status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &core.Transaction{ID: id, Status: status}, nil
}

func (s *PostgresStore) getAccountID(ctx context.Context, tx pgx.Tx, tenantID, userID uuid.UUID, currency, accType string) (uuid.UUID, error) {
	query := `SELECT id FROM accounts WHERE tenant_id=$1 AND user_id=$2 AND currency=$3 AND type=$4`
	var id uuid.UUID
	err := tx.QueryRow(ctx, query, tenantID, userID, currency, accType).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, nil
		}
		return uuid.Nil, err
	}
	return id, nil
}

func (s *PostgresStore) lockBalancesForUpdate(ctx context.Context, tx pgx.Tx, tenantID uuid.UUID, accountIDs []uuid.UUID) (map[uuid.UUID]*core.Balance, error) {
	query := `
		SELECT account_id, balance, version 
		FROM balances 
		WHERE tenant_id=$1 AND account_id = ANY($2) 
		ORDER BY account_id
		FOR UPDATE
	`
	rows, err := tx.Query(ctx, query, tenantID, accountIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	results := make(map[uuid.UUID]*core.Balance)
	for rows.Next() {
		var accID uuid.UUID
		var balStr string
		var ver int64
		if err := rows.Scan(&accID, &balStr, &ver); err != nil {
			return nil, err
		}
		results[accID] = &core.Balance{
			TenantID:  tenantID,
			AccountID: accID,
			Amount:    balStr,
			Version:   ver,
		}
	}
	return results, nil
}

func (s *PostgresStore) insertTransaction(ctx context.Context, tx pgx.Tx, t *core.Transaction) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO ledger_transactions (tenant_id, id, idempotency_key, type, status, created_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, t.TenantID, t.ID, t.IdempotencyKey, t.Type, t.Status, t.CreatedAt)
	return err
}

func (s *PostgresStore) insertEntries(ctx context.Context, tx pgx.Tx, entries []*core.Entry) error {
	rows := make([][]interface{}, len(entries))
	for i, e := range entries {
		rows[i] = []interface{}{e.TenantID, e.TransactionID, e.AccountID, e.Amount, e.Sequence, time.Now()}
	}
	_, err := tx.CopyFrom(
		ctx,
		pgx.Identifier{"ledger_entries"},
		[]string{"tenant_id", "transaction_id", "account_id", "amount", "sequence", "created_at"},
		pgx.CopyFromRows(rows),
	)
	return err
}

func (s *PostgresStore) updateBalances(ctx context.Context, tx pgx.Tx, balances []*core.Balance) error {
	batch := &pgx.Batch{}
	for _, bal := range balances {
		batch.Queue(`UPDATE balances SET balance=$1, version=$2 WHERE tenant_id=$3 AND account_id=$4`,
			bal.Amount, bal.Version, bal.TenantID, bal.AccountID)
	}
	br := tx.SendBatch(ctx, batch)
	defer br.Close()
	for i := 0; i < len(balances); i++ {
		_, err := br.Exec()
		if err != nil {
			return err
		}
	}
	return nil
}

// Helpers for Setup/Tests (Not via Execute)
func (s *PostgresStore) CreateAccount(ctx context.Context, acc *core.Account) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO accounts (tenant_id, id, user_id, currency, type)
		VALUES ($1, $2, $3, $4, $5)
	`, acc.TenantID, acc.ID, acc.UserID, acc.Currency, acc.Type)
	return err
}

func (s *PostgresStore) CreateBalance(ctx context.Context, bal *core.Balance) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO balances (tenant_id, account_id, balance, version, last_transaction_id)
		VALUES ($1, $2, $3, $4, $5)
	`, bal.TenantID, bal.AccountID, bal.Amount, bal.Version, uuid.Nil)
	return err
}

// Stub unused interface methods if necessary or keep them
func (s *PostgresStore) GetAccount(ctx context.Context, tenantID, userID uuid.UUID, currency, accType string) (*core.Account, error) {
	// Simple non-transactional read (or implicit TX)
	query := `SELECT id FROM accounts WHERE tenant_id=$1 AND user_id=$2 AND currency=$3 AND type=$4`
	var id uuid.UUID
	err := s.pool.QueryRow(ctx, query, tenantID, userID, currency, accType).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &core.Account{TenantID: tenantID, ID: id, UserID: userID, Currency: currency, Type: accType}, nil
}
