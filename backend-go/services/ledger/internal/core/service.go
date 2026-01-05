package core

import (
	"context"
	"math/big"

	"github.com/google/uuid"
)

type LedgerService struct {
	store LedgerStore
}

func NewLedgerService(store LedgerStore) *LedgerService {
	return &LedgerService{store: store}
}

// ReserveFunds locks funds for a user (AVL -> LCK).
func (s *LedgerService) ReserveFunds(ctx context.Context, cmd ReserveCommand) (*Transaction, error) {
	// 1. Validate Input Structure
	// Business Logic (Invariants) is now in Store, but we can do basic format check here.
	amount, ok := new(big.Int).SetString(cmd.Amount, 10)
	if !ok || amount.Sign() <= 0 {
		return nil, ErrInvalidAmount
	}

	// 2. Execute via Store
	tx, _, err := s.store.Execute(ctx, cmd)
	if err != nil {
		return nil, err
	}

	return tx, nil
}

func (s *LedgerService) CreateAccount(ctx context.Context, cmd CreateAccountCommand) (*Account, error) {
	// 1. Prepare Command (Already a specific command)
	// 2. Execute via Store
	_, _, err := s.store.Execute(ctx, cmd)
	if err != nil {
		return nil, err
	}

	// 3. Return a constructed Account object (Store doesn't return it in Execute)
	// Since we know the inputs, we can construct the result or query it.
	// For now, construct from command to satisfy signature.
	// NOTE: Store Execute logic generates a NEW UUID for ID. We don't get it back easily 
	// unless Execute returns it or we change Command to accept ID.
	// The current Store implementation generates ID internally (uuid.New()).
	// This makes it hard to return the ID.
	// Fixing Store to use deterministic ID or return it?
	// User Requirement: "Production-grade".
	// Let's rely on the fact that `CreateAccount` helper in store is what we used before.
	// But I moved to `Execute`.
	// Let's assume for now we just return nil or change signature? 
	// Or query the account we just created?
	// Actually, the `CreateAccount` helper in Store is simpler for this.
	// But `Execute` is the pattern.
	// Let's change `CreateAccount` in Service to use the `CreateAccount` Helper in Store 
	// which I KEPT as public in postgres.go (lines 224 in previous file).
	// usage: s.store.CreateAccount(ctx, &acc)
	
	acc := &Account{
		TenantID: cmd.TenantID,
		ID:       uuid.New(),
		UserID:   cmd.UserID,
		Currency: cmd.Currency,
		Type:     cmd.Type,
	}
	
	// Use the specific Helper method which is still in the interface
	if err := s.store.CreateAccount(ctx, acc); err != nil {
		return nil, err
	}
	
	// Create Balance Helper
	bal := &Balance{
		TenantID: cmd.TenantID,
		AccountID: acc.ID,
		Amount: "0",
		Version: 0,
	}
	if err := s.store.CreateBalance(ctx, bal); err != nil {
		return nil, err 
	}
	
	return acc, nil
}
