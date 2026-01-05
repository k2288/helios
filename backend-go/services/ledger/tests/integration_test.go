package tests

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

// To run: export DATABASE_URL="postgres://user:password@localhost:5432/ledger_db" && go test -v .

func TestLedgerIntegration(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("Skipping integration test: DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("Failed to connect to DB: %v", err)
	}
	defer pool.Close()

	// 1. Clean Slate (Danger: this truncates tables!)
	cleanDB(t, pool)

	// 2. Setup Service
	s := store.NewPostgresStore(pool)
	svc := core.NewLedgerService(s)

	// 3. Scenario: Happy Path
	t.Run("ReserveFunds_HappyPath", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "BTC"

		// Create Accounts (AVL + LCK)
		setupUser(t, pool, svc, tenantID, userID, currency, "1000", "0")

		// Reserve 100
		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "100",
			IdempotencyKey: "idemp-1",
		}
		tx, err := svc.ReserveFunds(ctx, cmd)
		if err != nil {
			t.Fatalf("Reserve failed: %v", err)
		}
		if tx.Status != "POSTED" {
			t.Errorf("Expected POSTED, got %s", tx.Status)
		}

		// Verify Balances
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "900")
		checkBalance(t, pool, tenantID, userID, currency, "LCK", "100")
	})

	// 4. Scenario: Idempotency
	t.Run("ReserveFunds_Idempotency", func(t *testing.T) {
		// Use same Tenant/User
		// Same Command
		// New Context
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "ETH"
		setupUser(t, pool, svc, tenantID, userID, currency, "500", "0")

		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "50",
			IdempotencyKey: "idemp-2",
		}

		// Call 1
		tx1, err := svc.ReserveFunds(ctx, cmd)
		if err != nil {
			t.Fatalf("First call failed: %v", err)
		}

		// Call 2
		tx2, err := svc.ReserveFunds(ctx, cmd)
		if err != nil {
			t.Fatalf("Second call failed: %v", err)
		}

		if tx1.ID != tx2.ID {
			t.Errorf("Idempotency failed: TX IDs differ %v vs %v", tx1.ID, tx2.ID)
		}

		// Check Balance (Should only be deducted once: 450)
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "450")
	})

	// 5. Scenario: Insufficient Funds
	t.Run("ReserveFunds_InsufficientFunds", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "USDT"
		setupUser(t, pool, svc, tenantID, userID, currency, "100", "0")

		cmd := core.ReserveCommand{
			TenantID:       tenantID,
			UserID:         userID,
			Currency:       currency,
			Amount:         "200", // Overdraft
			IdempotencyKey: "idemp-3",
		}
		_, err := svc.ReserveFunds(ctx, cmd)
		if err == nil {
			t.Fatal("Expected error, got nil")
		}
		if err != core.ErrInsufficientFunds {
			t.Errorf("Expected ErrInsufficientFunds, got %v", err)
		}

		// Balances untouched
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "100")
	})

	// 6. Scenario: Concurrency (Race Check)
	t.Run("ReserveFunds_Concurrency", func(t *testing.T) {
		tenantID := uuid.New()
		userID := uuid.New()
		currency := "DOGE"
		setupUser(t, pool, svc, tenantID, userID, currency, "1000", "0")

		// 10 concurrent requests of 10 each = 100 total
		count := 10
		amount := "10"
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
					Amount:         amount,
					IdempotencyKey: fmt.Sprintf("race-%d", idx),
				}
				_, err := svc.ReserveFunds(context.Background(), cmd)
				if err != nil {
					errCh <- err
				}
			}(i)
		}

		wg.Wait()
		close(errCh)

		for err := range errCh {
			t.Fatalf("Concurrent request failed: %v", err)
		}

		// Verify Final Balance: 1000 - 100 = 900
		checkBalance(t, pool, tenantID, userID, currency, "AVL", "900")
		checkBalance(t, pool, tenantID, userID, currency, "LCK", "100")
	})
}

// Helpers

func cleanDB(t *testing.T, pool *pgxpool.Pool) {
	_, err := pool.Exec(context.Background(), "TRUNCATE TABLE accounts, balances, ledger_transactions, ledger_entries CASCADE")
	if err != nil {
		t.Fatalf("Failed to truncate DB: %v", err)
	}
}

func setupUser(t *testing.T, pool *pgxpool.Pool, svc *core.LedgerService, tenant, user uuid.UUID, currency, avlAmt, lckAmt string) {
	ctx := context.Background()
	
	// Create AVL
	avlAcc, err := svc.CreateAccount(ctx, core.CreateAccountCommand{
		TenantID: tenant, UserID: user, Currency: currency, Type: "AVL",
	})
	if err != nil {
		t.Fatalf("Setup AVL failed: %v", err)
	}
	// Seed Fund
	if avlAmt != "0" {
		_, err := pool.Exec(ctx, "UPDATE balances SET balance=$1 WHERE tenant_id=$2 AND account_id=$3", 
			avlAmt, tenant, avlAcc.ID)
		if err != nil {
			t.Fatalf("Seed AVL failed: %v", err)
		}
	}

	// Create LCK
	lckAcc, err := svc.CreateAccount(ctx, core.CreateAccountCommand{
		TenantID: tenant, UserID: user, Currency: currency, Type: "LCK",
	})
	if err != nil {
		t.Fatalf("Setup LCK failed: %v", err)
	}
	if lckAmt != "0" {
		_, err := pool.Exec(ctx, "UPDATE balances SET balance=$1 WHERE tenant_id=$2 AND account_id=$3", 
			lckAmt, tenant, lckAcc.ID)
		if err != nil {
			t.Fatalf("Seed LCK failed: %v", err)
		}
	}
}

func checkBalance(t *testing.T, pool *pgxpool.Pool, tenant, user uuid.UUID, currency, typ, expected string) {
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
