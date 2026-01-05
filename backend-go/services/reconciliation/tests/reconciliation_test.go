package tests

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/helios/backend/services/reconciliation/internal/checker"
	"github.com/helios/backend/services/reconciliation/internal/reader"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestReconciliation(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("Skipping reconciliation test: DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer pool.Close()

	r := reader.NewLedgerReader(pool)
	c := checker.NewChecker(r)

	// Clean DB
	_, err = pool.Exec(ctx, "TRUNCATE TABLE accounts, balances, ledger_transactions, ledger_entries CASCADE")
	if err != nil {
		t.Fatalf("clean db: %v", err)
	}

	t.Run("Conservation_Fault", func(t *testing.T) {
		// Inject Malformed Transaction (Sum != 0)
		txID := uuid.New()
		tenantID := uuid.New()
		accID := uuid.New()
		
		// Insert Entry +100 ONLY (Sum = 100)
		_, err := pool.Exec(ctx, `
			INSERT INTO ledger_entries (tenant_id, transaction_id, account_id, amount, sequence, created_at)
			VALUES ($1, $2, $3, '100', 1, NOW())
		`, tenantID, txID, accID)
		if err != nil { t.Fatalf("insert fault: %v", err) }

		// Run Check
		violations, err := c.CheckConservation(ctx)
		if err != nil {
			t.Fatalf("CheckConservation failed: %v", err)
		}

		if len(violations) == 0 {
			t.Fatal("Expected violation, got none")
		}
		if violations[0].Type != "CONSERVATION_BROKEN" {
			t.Errorf("Expected CONSERVATION_BROKEN, got %s", violations[0].Type)
		}
		if violations[0].Details != "Sum is 100" {
			t.Errorf("Unexpected details: %s", violations[0].Details)
		}
	})

	t.Run("Solvency_Fault", func(t *testing.T) {
		// Inject Negative Balance
		tenantID := uuid.New()
		accID := uuid.New()
		
		// Create Balance row -50
		_, err := pool.Exec(ctx, `
			INSERT INTO balances (tenant_id, account_id, balance, version, last_transaction_id)
			VALUES ($1, $2, '-50', 1, $3)
		`, tenantID, accID, uuid.Nil)
		if err != nil { t.Fatalf("insert fault: %v", err) }

		// Run Check
		violations, err := c.CheckSolvency(ctx)
		if err != nil {
			t.Fatalf("CheckSolvency failed: %v", err)
		}

		if len(violations) == 0 {
			t.Fatal("Expected violation, got none")
		}
		if violations[0].Type != "NEGATIVE_BALANCE" {
			t.Errorf("Expected NEGATIVE_BALANCE, got %s", violations[0].Type)
		}
	})
	
	t.Run("Conservation_HappyPath", func(t *testing.T) {
		// Clean specific fault
		cleanDB(t, pool)
		
		// Insert Valid Tx
		txID := uuid.New()
		tenantID := uuid.New()
		acc1 := uuid.New()
		acc2 := uuid.New()
		
		// +100, -100
		_, err := pool.Exec(ctx, `
			INSERT INTO ledger_entries (tenant_id, transaction_id, account_id, amount, sequence, created_at)
			VALUES 
			($1, $2, $3, '100', 1, NOW()),
			($1, $2, $4, '-100', 2, NOW())
		`, tenantID, txID, acc1, acc2)
		if err != nil { t.Fatalf("insert valid: %v", err) }
		
		violations, err := c.CheckConservation(ctx)
		if err != nil { t.Fatalf("check failed: %v", err) }
		if len(violations) != 0 {
			t.Errorf("Expected 0 violations, got %d", len(violations))
		}
	})
}

func cleanDB(t *testing.T, pool *pgxpool.Pool) {
	_, err := pool.Exec(context.Background(), "TRUNCATE TABLE accounts, balances, ledger_transactions, ledger_entries CASCADE")
	if err != nil { t.Fatalf("Failed to clean: %v", err) }
}
