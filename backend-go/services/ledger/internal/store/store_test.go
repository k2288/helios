package store_test

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/helios/backend/services/ledger/internal/core"
	"github.com/helios/backend/services/ledger/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPostgresStore(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("Skipping store test: DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer pool.Close()

	s := store.NewPostgresStore(pool)

	// Clean DB before starting
	cleanDB(t, pool)

	t.Run("ReserveFunds_Atomic", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "BTC"
		setupAccount(t, s, pool, tenantID, userID, currency, "100")

		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "40",
			IdempotencyKey: "atomic-1",
		}

		tx, entries, err := s.Execute(ctx, cmd)
		if err != nil {
			t.Fatalf("Execute failed: %v", err)
		}

		if tx.Status != "POSTED" {
			t.Errorf("Expected POSTED, got %s", tx.Status)
		}
		if len(entries) != 2 {
			t.Errorf("Expected 2 entries, got %d", len(entries))
		}

		checkBalance(t, pool, tenantID, userID, currency, "AVL", "60")
		checkBalance(t, pool, tenantID, userID, currency, "LCK", "40")
	})

	t.Run("ReserveFunds_Insufficient", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "ETH"
		setupAccount(t, s, pool, tenantID, userID, currency, "50")

		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "100",
			IdempotencyKey: "insuff-1",
		}

		_, _, err := s.Execute(ctx, cmd)
		if err != core.ErrInsufficientFunds {
			t.Errorf("Expected ErrInsufficientFunds, got %v", err)
		}

		checkBalance(t, pool, tenantID, userID, currency, "AVL", "50")
	})

	t.Run("ReserveFunds_Idempotency", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "USDC"
		setupAccount(t, s, pool, tenantID, userID, currency, "1000")

		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "100",
			IdempotencyKey: "idem-1",
		}

		// First Call
		tx1, _, err := s.Execute(ctx, cmd)
		if err != nil {
			t.Fatalf("First call failed: %v", err)
		}

		// Second Call
		tx2, _, err := s.Execute(ctx, cmd)
		// Expectation: core.ErrIdempotencyHit or success with same TX?
		// Current impl returns (tx, nil, ErrIdempotencyHit)
		if err != core.ErrIdempotencyHit {
			t.Errorf("Expected ErrIdempotencyHit, got %v", err)
		}
		if tx1.ID != tx2.ID {
			t.Errorf("TX ID mismatch: %v vs %v", tx1.ID, tx2.ID)
		}

		// Balance check: only 100 deducted
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "900")
	})

	t.Run("ReserveFunds_Concurrency", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "SOL"
		setupAccount(t, s, pool, tenantID, userID, currency, "100")

		// 20 goroutines x 2 SOL
		count := 20
		reservedPerTx := "2"
		errCh := make(chan error, count)
		var wg sync.WaitGroup

		for i := 0; i < count; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				cmd := core.ReserveCommand{
					TenantID:       tenantID,
					UserID:         userID,
					Currency:       currency,
					Amount:         reservedPerTx,
					IdempotencyKey: fmt.Sprintf("conc-%d", idx),
				}
				_, _, err := s.Execute(context.Background(), cmd)
				if err != nil {
					errCh <- err
				}
			}(i)
		}
		wg.Wait()
		close(errCh)

		for err := range errCh {
			t.Fatalf("Concurrent execute failed: %v", err)
		}

		// Expected: 100 - (20 * 2) = 60
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "60")
		checkBalance(t, pool, tenantID, userID, currency, "LCK", "40")
	})
}

// Helpers

func cleanDB(t *testing.T, pool *pgxpool.Pool) {
	_, err := pool.Exec(context.Background(), "TRUNCATE TABLE accounts, balances, ledger_transactions, ledger_entries CASCADE")
	if err != nil {
		t.Fatalf("Failed to clean DB: %v", err)
	}
}

func setupAccount(t *testing.T, s *store.PostgresStore, pool *pgxpool.Pool, tenant, user uuid.UUID, currency, amount string) {
	ctx := context.Background()
	// Create AVL
	err := s.CreateAccount(ctx, &core.Account{
		TenantID: tenant, ID: uuid.New(), UserID: user, Currency: currency, Type: "AVL",
	})
	if err != nil {
		t.Fatalf("Create AVL failed: %v", err)
	}
	// Create LCK
	err = s.CreateAccount(ctx, &core.Account{
		TenantID: tenant, ID: uuid.New(), UserID: user, Currency: currency, Type: "LCK",
	})
	if err != nil {
		t.Fatalf("Create LCK failed: %v", err)
	}
	
	// Create Balances (Actually CreateAccount helper in Store ONLY creates Account, not balance?)
	// Wait, my previous `executeCreateAccount` in `Execute` did BOTH.
	// But `helper CreateAccount` in `postgres.go` (the one kept at bottom) only inserted Account?
	// Let's check `postgres.go` content at bottom.
	// Line 224: INSERT INTO accounts...
	// Line 236: CreateBalance helper.
	// So I need to call CreateBalance too.
	// Find Account IDs? The helper doesn't easily return them unless I query or generate ID outside.
	// I passed ID in `&core.Account{... ID: uuid.New() ...}` so I know it!
	
	// Update: I need to ensure Balance row exists first.
	// Actually, let's look at `setupAccount` logic above. 
	// I passed ID `uuid.New()`.
	// I need to insert Balance row.
	
	// Re-reading `postgres.go`:
	// `CreateAccount` helper only inserts account.
	// `CreateBalance` helper inserts balance.
	// I need to call `CreateBalance` too.
	
	// Wait, `executeCreateAccount` (atomic) does both.
	// Since I am in `store_test`, I can use `Execute` with `CreateAccountCommand` if I implemented it?
	// Yes, I implemented `case core.CreateAccountCommand`.
	// So I should use `Execute(ctx, CreateAccountCommand)` for setup to be clean!
	
	// But wait, `CreateAccountCommand` generates its own IDs inside `executeCreateAccount`.
	// It doesn't return them easily (returns nil, nil, nil).
	// So using `Execute` for setup makes it hard to know ID to seed updates.
	// I will stick to using the manual helpers `s.CreateAccount` and `s.CreateBalance` with known IDs.
	
	// ... (Previous logic assumes `setupAccount` implementation)
	
	// Seed Fund (Direct Update)
	// We need the Account ID of AVL.
	// I constructed it as `uuid.New()`. I should assume I captured it.
	// Let's refactor `setupAccount` to generate IDs.
	
	avlID := uuid.New()
	err = s.CreateAccount(ctx, &core.Account{
		TenantID: tenant, ID: avlID, UserID: user, Currency: currency, Type: "AVL",
	})
	if err != nil { t.Fatalf("Create AVL: %v", err) }
	
	err = s.CreateBalance(ctx, &core.Balance{
		TenantID: tenant, AccountID: avlID, Amount: amount, Version: 0,
	})
	if err != nil { t.Fatalf("Create AVL Bal: %v", err) }
	
	lckID := uuid.New()
	err = s.CreateAccount(ctx, &core.Account{
		TenantID: tenant, ID: lckID, UserID: user, Currency: currency, Type: "LCK",
	})
	if err != nil { t.Fatalf("Create LCK: %v", err) }
	
	err = s.CreateBalance(ctx, &core.Balance{
		TenantID: tenant, AccountID: lckID, Amount: "0", Version: 0,
	})
	if err != nil { t.Fatalf("Create LCK Bal: %v", err) }
}

func checkBalance(t *testing.T, pool *pgxpool.Pool, tenant, user uuid.UUID, currency, typ, expected string) {
	// reuse check logic
	var bal string
	err := pool.QueryRow(context.Background(), `
		SELECT b.balance 
		FROM balances b
		JOIN accounts a ON a.id = b.account_id
		WHERE a.tenant_id=$1 AND a.user_id=$2 AND a.currency=$3 AND a.type=$4
	`, tenant, user, currency, typ).Scan(&bal)
	if err != nil {
		t.Fatalf("CheckBalance query failed: %v", err)
	}
	
	expBig, _ := new(big.Int).SetString(expected, 10)
	gotBig, _ := new(big.Int).SetString(bal, 10)
	if expBig.Cmp(gotBig) != 0 {
		t.Errorf("Balance mismatch for %s. Expected %s, got %s", typ, expected, bal)
	}
}
