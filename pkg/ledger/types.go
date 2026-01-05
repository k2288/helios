package ledger

import (
	"math/big"
	"time"

	"github.com/google/uuid"
)

// =============================================================================
// DOMAIN ENUMS
// =============================================================================

type AccountType string

const (
	AccountTypeAvailable AccountType = "AVL"
	AccountTypeLocked    AccountType = "LCK"
	AccountTypeSystemHot AccountType = "HOT"
	AccountTypeSystemFee AccountType = "FEES"
	AccountTypeExt       AccountType = "EXT"
)

type TransactionType string

const (
	TxTypeDeposit    TransactionType = "DEPOSIT"
	TxTypeTrade      TransactionType = "TRADE"
	TxTypeWithdrawal TransactionType = "WITHDRAWAL"
	TxTypeInternal   TransactionType = "INTERNAL"
)

type TransactionStatus string

const (
	TxStatusPending  TransactionStatus = "PENDING"
	TxStatusPosted   TransactionStatus = "POSTED"
	TxStatusRejected TransactionStatus = "REJECTED"
)

// =============================================================================
// DOMAIN MODELS
// =============================================================================

// Account represents a ledger account.
type Account struct {
	TenantID  uuid.UUID
	ID        uuid.UUID
	UserID    *uuid.UUID // Nullable for system accounts
	Currency  string
	Type      AccountType
	Metadata  map[string]interface{}
	CreatedAt time.Time
}

// Transaction represents the header of a ledger operation.
type Transaction struct {
	TenantID       uuid.UUID
	ID             uuid.UUID
	IdempotencyKey string
	Type           TransactionType
	Status         TransactionStatus
	ReferenceID    string
	Metadata       map[string]interface{}
	CreatedAt      time.Time
}

// Entry represents a single line item in a transaction.
type Entry struct {
	TenantID      uuid.UUID
	TransactionID uuid.UUID
	AccountID     uuid.UUID
	Sequence      int
	Amount        *big.Int // Signed Integer.
	CreatedAt     time.Time
}

// Balance represents the materialized state of an account.
type Balance struct {
	TenantID        uuid.UUID
	AccountID       uuid.UUID
	Currency        string
	Amount          *big.Int
	LastTransaction uuid.UUID
	UpdatedAt       time.Time
}

// =============================================================================
// COMMAND DTOs (The Write API)
// =============================================================================

// CreateTransactionCmd is the input for creating a new ledger movement.
type CreateTransactionCmd struct {
	TenantID       uuid.UUID
	IdempotencyKey string
	Type           TransactionType
	ReferenceID    string
	Metadata       map[string]interface{}
	Entries        []EntryCmd
}

// EntryCmd represents a proposed movement in a command.
type EntryCmd struct {
	AccountID uuid.UUID
	Amount    *big.Int // Signed
}

// =============================================================================
// SERVICE INTERFACE
// =============================================================================

// LedgerService defines the authoritative interface for the ledger.
type LedgerService interface {
	// CreateAccount defines a new account in the ledger.
	CreateAccount(cmd CreateAccountCmd) (*Account, error)

	// GetBalance retrieves the authoritative balance (Snapshot).
	GetBalance(tenantID, accountID uuid.UUID) (*Balance, error)

	// ExecuteTransaction processes a CreateTransactionCmd.
	// It is Idempotent, Atomic, and Solvency-Checked.
	ExecuteTransaction(cmd CreateTransactionCmd) (*Transaction, error)
}

type CreateAccountCmd struct {
	TenantID uuid.UUID
	UserID   *uuid.UUID
	Currency string
	Type     AccountType
	Metadata map[string]interface{}
}
