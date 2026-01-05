package worker_test

import (
	"context"
	"encoding/json"
	"math/big"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/helios/backend/services/ledger/internal/core"
	"github.com/helios/backend/services/ledger/internal/store"
	"github.com/helios/backend/services/ledger/internal/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

// MockReader
type MockReader struct {
	mu        sync.Mutex
	msgs      []kafka.Message
	committed []kafka.Message
	ptr       int
}

func (m *MockReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ptr >= len(m.msgs) {
		// Block forever to simulate "caught up"
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	msg := m.msgs[m.ptr]
	m.ptr++
	return msg, nil
}

func (m *MockReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.committed = append(m.committed, msgs...)
	return nil
}

func (m *MockReader) Close() error { return nil }

func TestTradeConsumer(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("Skipping consumer test: DATABASE_URL not set")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer pool.Close()
	s := store.NewPostgresStore(pool)
	cleanDB(t, pool) // Reuse cleanDB logic, implement locally here

	// Setup Accounts
	tenantID := uuid.New()
	makerID := uuid.New()
	takerID := uuid.New()
	matchID := uuid.New()

	// 1. Setup Maker (Seller) has BTC Locked, needs USDT
	// 2. Setup Taker (Buyer) has USDT Locked, needs BTC
	// Trade: 1 BTC @ 50000 USDT
	base := "BTC"
	quote := "USDT"
	
	setupAccount(t, s, tenantID, makerID, base, "0", "1")    // Maker LCK=1 BTC
	setupAccount(t, s, tenantID, makerID, quote, "0", "0")   // Maker AVL=0 USDT
	
	setupAccount(t, s, tenantID, takerID, quote, "0", "50000") // Taker LCK=50000 USDT
	setupAccount(t, s, tenantID, takerID, base, "0", "0")      // Taker AVL=0 BTC

	// Create JSON Payload
	report := worker.ExecutionReport{
		MatchID:  matchID,
		Symbol:   "BTC-USDT",
		Price:    "50000",
		Quantity: "1",
		Maker: worker.SideInfo{
			UserID: makerID, Side: "SELL", OrderID: uuid.New(),
		},
		Taker: worker.SideInfo{
			UserID: takerID, Side: "BUY", OrderID: uuid.New(),
		},
	}
	data, _ := json.Marshal(worker.CloudEvent{Type: "market.match", Data: report})

	// Create Message
	msg := kafka.Message{
		Topic:  "market.match",
		Offset: 101,
		Key:    []byte(matchID.String()),
		Value:  data,
		Headers: []kafka.Header{
			{Key: "X-Tenant-ID", Value: []byte(tenantID.String())},
			{Key: "X-Idempotency-Key", Value: []byte(matchID.String())},
		},
	}

	reader := &MockReader{msgs: []kafka.Message{msg, msg}} // Two identical messages
	consumer := worker.NewTradeConsumer(s, reader)

	// Run Consumer in BG
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		consumer.Start(ctx)
	}()

	// Wait for processing (Simulated)
	time.Sleep(2 * time.Second)
	cancel()
	wg.Wait()

	// Verify Commit Count (Should be 2, because idempotent success commits too)
	reader.mu.Lock()
	commits := len(reader.committed)
	reader.mu.Unlock()
	if commits != 2 {
		t.Errorf("Expected 2 commits (1 success, 1 idempotent), got %d", commits)
	}

	// Verify Balances
	// Maker: -1 BTC (LCK), +50000 USDT (AVL)
	checkBalance(t, pool, tenantID, makerID, base, "LCK", "0")
	checkBalance(t, pool, tenantID, makerID, quote, "AVL", "50000")
	
	// Taker: -50000 USDT (LCK), +1 BTC (AVL)
	checkBalance(t, pool, tenantID, takerID, quote, "LCK", "0")
	checkBalance(t, pool, tenantID, takerID, base, "AVL", "1")
}

// Helpers (Copied for isolation)

func cleanDB(t *testing.T, pool *pgxpool.Pool) {
	_, err := pool.Exec(context.Background(), "TRUNCATE TABLE accounts, balances, ledger_transactions, ledger_entries CASCADE")
	if err != nil { t.Fatalf("Failed to clean: %v", err) }
}

func setupAccount(t *testing.T, s *store.PostgresStore, tenant, user uuid.UUID, currency, avl, lck string) {
	ctx := context.Background()
	// Create AVL
	_ = s.CreateAccount(ctx, &core.Account{TenantID: tenant, ID: uuid.New(), UserID: user, Currency: currency, Type: "AVL"})
	// Assume ID known? Actually we don't know ID easily unless we replicate logic.
	// But checkBalance uses User/Type query so it's fine.
	// Wait, we need to SEED AVL to 'avl' and LCK to 'lck'.
	// CreateAccount helper logic:
	// I need helper that creates AND seeds.
	// Let's rely on finding standard IDs.
	
	// Re-implement create+seed here for test robustness
	avlID := uuid.New()
	s.CreateAccount(ctx, &core.Account{TenantID: tenant, ID: avlID, UserID: user, Currency: currency, Type: "AVL"})
	s.CreateBalance(ctx, &core.Balance{TenantID: tenant, AccountID: avlID, Amount: avl, Version: 0})

	lckID := uuid.New()
	s.CreateAccount(ctx, &core.Account{TenantID: tenant, ID: lckID, UserID: user, Currency: currency, Type: "LCK"})
	s.CreateBalance(ctx, &core.Balance{TenantID: tenant, AccountID: lckID, Amount: lck, Version: 0})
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
		t.Errorf("Balance mismatch for %s %s. Expected %s, got %s", user, typ, expected, bal)
	}
}
