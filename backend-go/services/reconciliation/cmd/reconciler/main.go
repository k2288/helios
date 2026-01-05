package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/helios/backend/services/reconciliation/internal/checker"
	"github.com/helios/backend/services/reconciliation/internal/reader"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	log.Println("Starting Reconciler...")
	
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		log.Fatal("DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("Unable to connect to database: %v", err)
	}
	defer pool.Close()

	r := reader.NewLedgerReader(pool)
	c := checker.NewChecker(r)

	// Mode: Run Once
	if err := runChecks(ctx, c); err != nil {
		log.Fatalf("Reconciliation Failed: %v", err)
	}
	
	log.Println("Reconciliation Passed. System Clean.")
}

func runChecks(ctx context.Context, c *checker.Checker) error {
	// 1. Conservation (Audit Transactions)
	log.Println("Running Conservation Check...")
	start := time.Now()
	violations, err := c.CheckConservation(ctx)
	if err != nil {
		return err
	}
	if len(violations) > 0 {
		report(violations)
		return fmtViolations(violations)
	}
	log.Printf("Conservation OK (Time: %s)", time.Since(start))

	// 2. Solvency (Audit Balances)
	log.Println("Running Solvency Check...")
	start = time.Now()
	violations, err = c.CheckSolvency(ctx)
	if err != nil {
		return err
	}
	if len(violations) > 0 {
		report(violations)
		return fmtViolations(violations)
	}
	log.Printf("Solvency OK (Time: %s)", time.Since(start))

	return nil
}

func report(vs []checker.Violation) {
	for _, v := range vs {
		log.Printf("VIOLATION [%s] %s %s: %s", v.Severity, v.Type, v.ResourceID, v.Details)
	}
}

func fmtViolations(vs []checker.Violation) error {
	// Return first specific error or generic
	return os.ErrInvalid // Signal failure
}
