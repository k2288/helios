package ledger

import (
	"context"

	"github.com/google/uuid"
)

// LedgerService defines the authoritative interface for the ledger.
type LedgerService interface {
	// CreateAccount defines a new account in the ledger.
	CreateAccount(ctx context.Context, cmd CreateAccountCmd) (*Account, error)

	// GetBalance retrieves the authoritative balance (Snapshot).
	GetBalance(ctx context.Context, tenantID, accountID uuid.UUID) (*Balance, error)

	// ExecuteTransaction processes a CreateTransactionCmd.
	// It is Idempotent, Atomic, and Solvency-Checked.
	ExecuteTransaction(ctx context.Context, cmd CreateTransactionCmd) (*Transaction, error)
}
